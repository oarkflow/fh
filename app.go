package fh

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/oarkflow/fh/internal/http3"
	"github.com/oarkflow/fh/kernel"
	"github.com/oarkflow/fh/mira"
)

type Map map[string]any

// ErrorCountOverflowCode identifies the aggregate returned by ErrorCount for
// error codes omitted after the per-app metric cardinality limit is reached.
const ErrorCountOverflowCode = "__fh_overflow__"

const (
	maxTrackedErrorCodes = 256
	maxErrorCodeBytes    = 128
)

// ErrorHandler handles errors returned from route handlers and middleware.
type ErrorHandler func(Ctx, error)

// NotFoundHandler handles requests that do not match any route.
type NotFoundHandler func(Ctx) error

// MethodNotAllowedHandler handles requests whose path matches one or more
// routes but whose method is not allowed. allowed is already ordered for the
// Allow header.
type MethodNotAllowedHandler func(Ctx, []string) error

// OptionsHandler handles automatic OPTIONS responses for matched routes and
// server-wide OPTIONS * requests. allowed is already ordered for the Allow
// header.
type OptionsHandler func(Ctx, []string) error

// ── Lifecycle events ───────────────────────────────────────────────────────

// HookFunc is a lifecycle hook with optional error propagation.
type HookFunc func() error

// Hooks groups all application lifecycle hooks.
type Hooks struct {
	onListen   []HookFunc
	onShutdown []func(context.Context) error
	onConnect  []func(net.Conn)
	onClose    []func(net.Conn)
	onError    []func(error)
	onRoute    []func(RouteInfo)
}

// ── Config ─────────────────────────────────────────────────────────────────

// Config holds server configuration.
type Config struct {
	secureIdleTimeoutExplicit      bool
	secureHTTP2IdleTimeoutExplicit bool
	secureHeaderListExplicit       bool
	// Kernel enables Linux epoll/io_uring accept reactors, SO_REUSEPORT CPU steering,
	// socket tuning and optional XDP packet admission. Portable serving remains the fallback.
	Kernel KernelConfig
	// SecureByDefault enables the framework's fail-closed protocol and response
	// baseline. It is resolved once while the app is built, so disabled servers
	// pay no request-path cost. Application-specific authentication,
	// authorization, CORS, CSRF, rate-limit, and Host allow-list (AllowedHosts)
	// policies must still be installed explicitly because the framework cannot
	// infer them safely. This is true of every mode, including
	// ModeProduction/NewProduction — "production mode" and "secure by default"
	// are two separate, narrower-than-they-sound opt-ins. See
	// docs/production-readiness.md.
	SecureByDefault bool
	// DeploymentSecurityGate enables opt-in startup validation.
	DeploymentSecurityGate *DeploymentSecurityConfig
	// Mode controls secure default and compliance validation behavior.
	Mode Mode
	// Compliance enables business/professional/enterprise/security evidence endpoints and profiles.
	Compliance ComplianceConfig
	// Audit configures compliance-grade business/security audit records.
	Audit AuditConfig
	// Redaction controls sensitive field masking across audit, logs, journals and examples.
	Redaction   RedactionConfig
	ReadTimeout time.Duration
	// ReadHeaderTimeout bounds request-line and header reads independently from
	// the body budget. It starts when the first request byte arrives, preventing
	// slowloris clients from extending a deadline one byte at a time.
	ReadHeaderTimeout time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	// HandlerTimeout bounds handler execution through Ctx.Context. It is
	// independent from WriteTimeout so long-lived streaming responses can refresh
	// socket write deadlines without inheriting an arbitrary handler lifetime.
	// Zero means no framework-level handler deadline.
	HandlerTimeout time.Duration
	// RequestBodyTimeout is an absolute budget for receiving one request body.
	RequestBodyTimeout time.Duration
	// StreamRequestBody defers request-body buffering and enables
	// Ctx.StreamBody for upload endpoints. Unconsumed bodies are drained before
	// keep-alive reuse; Body and BodyParser still materialize the body on demand.
	StreamRequestBody bool
	// TLSHandshakeTimeout bounds the server-side TLS handshake.
	TLSHandshakeTimeout time.Duration
	// HTTP2IdleTimeout bounds the interval between HTTP/2 frames.
	HTTP2IdleTimeout time.Duration
	// HTTP3IdleTimeout bounds the QUIC/HTTP/3 connection idle timeout.
	HTTP3IdleTimeout time.Duration
	// EnableHTTP3 starts an HTTP/3 UDP listener alongside ListenTLS /
	// ListenTLSContext and configures HTTP/3 options on the App.
	EnableHTTP3 bool
	// HTTP3 configures QUIC and HTTP/3 server limits when HTTP/3 is enabled.
	HTTP3 HTTP3Options
	MaxConnections   int
	// MaxConnectionsPerIP limits simultaneously open TCP connections from one
	// socket peer. It is enforced before TLS handshakes and HTTP parsing. Zero
	// disables the per-peer limit; SecureByDefault caps it at 100.
	MaxConnectionsPerIP int
	// MaxInFlightRequests caps requests concurrently executing in handlers across
	// the whole server. Zero disables the check. SecureByDefault supplies a
	// default when unset; an explicit positive value overrides that default.
	MaxInFlightRequests int64
	// MaxGoroutines rejects new requests once runtime.NumGoroutine() (sampled at
	// ResourceCheckInterval) exceeds this bound. Zero disables the check.
	// SecureByDefault supplies a default as defense-in-depth against
	// slowloris-style goroutine exhaustion beyond connection/timeout limits.
	MaxGoroutines int
	// MaxHeapBytes sheds requests when sampled heap allocation exceeds this
	// bound. Before shedding, it makes one throttled GC attempt to reclaim garbage.
	// Zero disables the check. SecureByDefault supplies a default.
	MaxHeapBytes uint64
	// ResourceCheckInterval controls how often goroutine/heap stats are resampled
	// for MaxGoroutines/MaxHeapBytes. Defaults to 250ms.
	ResourceCheckInterval time.Duration
	// DisablePanicRecovery removes the application-level panic recovery defer from
	// every request. It is useful for trusted benchmark/edge deployments that use
	// process supervision or explicit recover middleware. Leave false for robust
	// production defaults.
	DisablePanicRecovery bool
	// SafeParams forces route params to be copied into stable strings. Leave false
	// for high-throughput handlers; turn on only when params are stored after the request.
	SafeParams bool
	// CaptureResponseBody keeps a copy of every response for middleware/tests.
	// It is disabled by default; reliability/cache middleware opt in per request.
	CaptureResponseBody bool
	// SendDateHeader emits an RFC 9110 Date header on HTTP/1.1 responses. It is
	// disabled by default because modern high-throughput frameworks omit it on
	// benchmark hot paths and the Date line costs bytes plus append work on every
	// response. Enable it at your edge/origin boundary when required by policy.
	SendDateHeader bool
	// SendKeepAliveHeader emits an explicit Connection: keep-alive header for
	// HTTP/1.1 keep-alive responses. It is disabled by default because keep-alive
	// is implicit in HTTP/1.1; Connection: close is still emitted when needed.
	SendKeepAliveHeader bool
	// ServerHeader, when non-empty, is sent as the Server response header.
	// Empty by default (no Server header sent) for security. New and
	// NewWithConfig panic if the value contains invalid HTTP field bytes or
	// exceeds 16 KiB.
	ServerHeader string
	// AllowedHosts restricts Host/:authority values accepted by the server.
	// An empty list preserves the historical behavior and accepts any host.
	AllowedHosts []string
	// ContentSecurityPolicy adds a CSP response header when hardening is active.
	// Keep it empty for APIs; set it for browser-facing HTML endpoints.
	ContentSecurityPolicy string
	ReadBufferSize        int
	// WriteBufferSize is the initial size of the per-connection write buffer.
	// New and NewFast grow it on demand when zero; NewWithConfig defaults it to
	// ReadBufferSize. Tune it with workload measurements.
	WriteBufferSize    int
	MaxRequestBodySize int
	// MaxBufferedRequestBytes is an opt-in process-wide ceiling for request
	// bodies held in memory. Zero disables the ceiling.
	MaxBufferedRequestBytes int64
	// MaxBufferedResponseBytes is an opt-in process-wide ceiling for response
	// bodies held by transforms and buffered response streams.
	MaxBufferedResponseBytes int64
	MaxHeaderListSize        int
	MaxHeaderCount           int
	MaxRequestLineSize       int
	MaxConcurrentStreams     uint32
	DisableKeepAlive         bool
	DisableHTTP2             bool
	// DisableH2C rejects cleartext HTTP/2 prior knowledge and HTTP/1.1 h2c
	// upgrades while retaining HTTP/2 over TLS/ALPN.
	DisableH2C bool
	// HSTSPreload enables the HSTS preload directive when SecureByDefault is active.
	// Submit the domain to hstspreload.org after enabling.
	HSTSPreload      bool
	ErrorHandler     ErrorHandler
	NotFoundHandler  NotFoundHandler
	MethodNotAllowed MethodNotAllowedHandler
	OptionsHandler   OptionsHandler
	// RequestHeadHandler runs after request-line/header validation and route
	// matching but before 100-continue and body reads. Return nil without writing
	// a response to accept the body; return an error or write a response to reject
	// it early. The handler must not attempt to read Body.
	RequestHeadHandler HandlerFunc
	// ConnContext derives the base context for each accepted connection. The
	// returned context is inherited by every request on that connection and is
	// canceled when the connection closes. A nil return uses context.Background.
	ConnContext func(context.Context, net.Conn) context.Context
	// BaseContext supplies the parent context for a serving listener. It is
	// called once when serving starts; a nil return uses context.Background.
	BaseContext    func(net.Listener) context.Context
	Logger         Logger
	TemplateEngine TemplateEngine
	// SharedState supplies isolated, interface-based state stores to sessions,
	// rate limits, replay protection, caches, cluster coordination and other
	// features. The App owns the provider and closes it during graceful
	// shutdown after user shutdown hooks have completed.
	SharedState SharedStateProvider
	// Reliability enables request journal, idempotency, and durable async queue.
	Reliability ReliabilityConfig
	// Environment controls safe error exposure defaults. Use EnvDevelopment locally and EnvProduction in production.
	Environment Environment
	// ErrorOptions controls RFC 9457 problem details, redaction, and debug extensions.
	ErrorOptions ErrorOptions
	// Debug exposes private error causes in 500 responses. Keep disabled in production.
	Debug bool
	// ShutdownTimeout is the maximum duration to wait for active connections to
	// complete during graceful shutdown. Zero means wait indefinitely.
	ShutdownTimeout time.Duration
	// StartupBanner controls the optional pretty ASCII startup message printed
	// when Serve starts. It is enabled by default and can be disabled for tests,
	// embedded deployments, JSON-only logs, or process supervisors.
	StartupBanner StartupBannerConfig
}

var defaultConfig = Config{
	ReadTimeout:           10 * time.Second,
	WriteTimeout:          30 * time.Second,
	IdleTimeout:           120 * time.Second,
	ReadHeaderTimeout:     5 * time.Second,
	RequestBodyTimeout:    10 * time.Second,
	ReadBufferSize:        16384,
	MaxRequestBodySize:    4 << 20,
	MaxHeaderListSize:     64 << 10,
	MaxHeaderCount:        64,
	MaxRequestLineSize:    8 << 10,
	MaxConcurrentStreams:  128,
	MaxConnections:        10_000,
	TLSHandshakeTimeout:   10 * time.Second,
	HTTP2IdleTimeout:      120 * time.Second,
	HTTP3IdleTimeout:      30 * time.Second,
	Environment:           EnvProduction,
	ErrorOptions:          ErrorOptions{Environment: EnvProduction},
	ResourceCheckInterval: 250 * time.Millisecond,
	StartupBanner:         StartupBannerConfig{Color: true},
}

const maxServerHeaderCount = 1024

// Option is a functional option for configuring an App via New.
type Option func(*Config)

func WithReadTimeout(d time.Duration) Option {
	return func(c *Config) { c.ReadTimeout = d }
}
func WithReadHeaderTimeout(d time.Duration) Option {
	return func(c *Config) { c.ReadHeaderTimeout = d }
}
func WithWriteTimeout(d time.Duration) Option {
	return func(c *Config) { c.WriteTimeout = d }
}
func WithIdleTimeout(d time.Duration) Option {
	return func(c *Config) { c.IdleTimeout = d; c.secureIdleTimeoutExplicit = true }
}
func WithHandlerTimeout(d time.Duration) Option {
	return func(c *Config) { c.HandlerTimeout = d }
}
func WithRequestBodyTimeout(d time.Duration) Option {
	return func(c *Config) { c.RequestBodyTimeout = d }
}
func WithStreamRequestBody(enabled bool) Option {
	return func(c *Config) { c.StreamRequestBody = enabled }
}
func WithTLSHandshakeTimeout(d time.Duration) Option {
	return func(c *Config) { c.TLSHandshakeTimeout = d }
}
func WithHTTP2IdleTimeout(d time.Duration) Option {
	return func(c *Config) { c.HTTP2IdleTimeout = d; c.secureHTTP2IdleTimeoutExplicit = true }
}
func WithHTTP3IdleTimeout(d time.Duration) Option {
	return func(c *Config) { c.HTTP3IdleTimeout = d }
}
func WithEnableHTTP3(enabled bool) Option {
	return func(c *Config) { c.EnableHTTP3 = enabled }
}
func WithHTTP3Options(opts HTTP3Options) Option {
	return func(c *Config) { c.HTTP3 = opts }
}
func WithShutdownTimeout(d time.Duration) Option {
	return func(c *Config) { c.ShutdownTimeout = d }
}
func WithMaxConnections(n int) Option {
	return func(c *Config) { c.MaxConnections = n }
}
func WithMaxConnectionsPerIP(n int) Option {
	return func(c *Config) { c.MaxConnectionsPerIP = n }
}
func WithMaxInFlightRequests(n int64) Option {
	return func(c *Config) { c.MaxInFlightRequests = n }
}
func WithMaxGoroutines(n int) Option {
	return func(c *Config) { c.MaxGoroutines = n }
}
func WithMaxHeapBytes(n uint64) Option {
	return func(c *Config) { c.MaxHeapBytes = n }
}
func WithResourceCheckInterval(d time.Duration) Option {
	return func(c *Config) { c.ResourceCheckInterval = d }
}
func WithReadBufferSize(n int) Option {
	return func(c *Config) { c.ReadBufferSize = n }
}
func WithWriteBufferSize(n int) Option {
	return func(c *Config) { c.WriteBufferSize = n }
}
func WithMaxRequestBodySize(n int) Option {
	return func(c *Config) { c.MaxRequestBodySize = n }
}
func WithMaxBufferedRequestBytes(n int64) Option {
	return func(c *Config) { c.MaxBufferedRequestBytes = n }
}
func WithMaxBufferedResponseBytes(n int64) Option {
	return func(c *Config) { c.MaxBufferedResponseBytes = n }
}
func WithMaxHeaderListSize(n int) Option {
	return func(c *Config) { c.MaxHeaderListSize = n; c.secureHeaderListExplicit = true }
}
func WithMaxHeaderCount(n int) Option {
	return func(c *Config) { c.MaxHeaderCount = n }
}
func WithMaxRequestLineSize(n int) Option {
	return func(c *Config) { c.MaxRequestLineSize = n }
}
func WithMaxConcurrentStreams(n uint32) Option {
	return func(c *Config) { c.MaxConcurrentStreams = n }
}
func WithDisablePanicRecovery(disabled bool) Option {
	return func(c *Config) { c.DisablePanicRecovery = disabled }
}
func WithSafeParams(enabled bool) Option {
	return func(c *Config) { c.SafeParams = enabled }
}
func WithCaptureResponseBody(enabled bool) Option {
	return func(c *Config) { c.CaptureResponseBody = enabled }
}
func WithSendDateHeader(enabled bool) Option {
	return func(c *Config) { c.SendDateHeader = enabled }
}
func WithSendKeepAliveHeader(enabled bool) Option {
	return func(c *Config) { c.SendKeepAliveHeader = enabled }
}

// WithSecureByDefault enables the fail-closed framework security baseline.
// It is equivalent to setting Config.SecureByDefault.
//
// This supplies protocol input (buffer/connection/body-size limits) defaults
// and hardens response headers (HSTS, COOP/CORP, Referrer-Policy, ...). Explicit
// positive limits and timeouts override the supplied defaults. It does
// NOT add authentication, authorization, CSRF protection, rate limiting, or
// a Host allow-list — see Config.SecureByDefault and NewProduction for the
// full scope, and mount mw/basicauth/mw/apikey/mw/session (or another
// principal extractor), mw/csrf, mw/ratelimiter, and WithAllowedHosts
// explicitly for those.
func WithSecureByDefault(enabled bool) Option {
	return func(c *Config) { c.SecureByDefault = enabled }
}

// WithHardenedProduction applies a bounded production transport profile and
// enables the deployment gate. Hosts and deployment topology are supplied by
// the caller because neither can be inferred safely by the framework.
func WithHardenedProduction(hosts []string, gate DeploymentSecurityConfig) Option {
	return func(c *Config) {
		c.Mode = ModeProduction
		c.SecureByDefault = true
		c.DisableH2C = true
		c.StreamRequestBody = true
		c.MaxBufferedRequestBytes = 64 << 20
		c.MaxBufferedResponseBytes = 64 << 20
		c.AllowedHosts = append([]string(nil), hosts...)
		copyGate := gate
		copyGate.TrustedProxyCIDRs = append([]string(nil), gate.TrustedProxyCIDRs...)
		c.DeploymentSecurityGate = &copyGate
	}
}
func WithDeploymentSecurityGate(gate DeploymentSecurityConfig) Option {
	return func(c *Config) {
		copyGate := gate
		copyGate.TrustedProxyCIDRs = append([]string(nil), gate.TrustedProxyCIDRs...)
		c.DeploymentSecurityGate = &copyGate
	}
}
func WithDisableKeepAlive(disabled bool) Option {
	return func(c *Config) { c.DisableKeepAlive = disabled }
}
func WithDisableHTTP2(disabled bool) Option {
	return func(c *Config) { c.DisableHTTP2 = disabled }
}
func WithDisableH2C(disabled bool) Option {
	return func(c *Config) { c.DisableH2C = disabled }
}
func WithDebug(enabled bool) Option {
	return func(c *Config) { c.Debug = enabled }
}
func WithErrorHandler(h ErrorHandler) Option {
	return func(c *Config) { c.ErrorHandler = h }
}
func WithNotFoundHandler(h NotFoundHandler) Option {
	return func(c *Config) { c.NotFoundHandler = h }
}
func WithMethodNotAllowedHandler(h MethodNotAllowedHandler) Option {
	return func(c *Config) { c.MethodNotAllowed = h }
}
func WithOptionsHandler(h OptionsHandler) Option {
	return func(c *Config) { c.OptionsHandler = h }
}
func WithRequestHeadHandler(h HandlerFunc) Option {
	return func(c *Config) { c.RequestHeadHandler = h }
}
func WithConnContext(fn func(context.Context, net.Conn) context.Context) Option {
	return func(c *Config) { c.ConnContext = fn }
}
func WithBaseContext(fn func(net.Listener) context.Context) Option {
	return func(c *Config) { c.BaseContext = fn }
}
func WithLogger(l Logger) Option {
	return func(c *Config) { c.Logger = l }
}
func WithTemplateEngine(te TemplateEngine) Option {
	return func(c *Config) { c.TemplateEngine = te }
}

// WithSharedState configures the application-level shared-state provider. The
// App assumes lifecycle ownership and closes provider during graceful
// shutdown. Resolve isolated stores with App.StateStore or App.MustStateStore.
func WithSharedState(provider SharedStateProvider) Option {
	return func(c *Config) { c.SharedState = provider }
}
func WithReliability(r ReliabilityConfig) Option {
	return func(c *Config) { c.Reliability = r }
}
func WithEnvironment(env Environment) Option {
	return func(c *Config) { c.Environment = env }
}
func WithErrorOptions(eo ErrorOptions) Option {
	return func(c *Config) { c.ErrorOptions = eo }
}
func WithCompliance(cc ComplianceConfig) Option {
	return func(c *Config) { c.Compliance = cc }
}

// WithComplianceEndpointAuth sets (without disturbing any other Compliance
// field already set by an earlier option, e.g. NewEnterprise's defaults)
// the auth middleware guarding the /_fh/* compliance/health/runtime
// introspection endpoints mounted when Compliance.ExposeEndpoints is true.
// Apply this after NewEnterprise/NewProduction, or ExposeEndpoints mounts
// those routes with no authentication.
func WithComplianceEndpointAuth(middleware ...HandlerFunc) Option {
	return func(c *Config) { c.Compliance.EndpointAuth = middleware }
}

// WithMode selects the runtime profile. ModeFast keeps benchmark-oriented
// defaults; ModeProduction and ModeStrict enable safer network defaults.
func WithMode(mode Mode) Option {
	return func(c *Config) { c.Mode = mode }
}

func WithServerHeader(header string) Option {
	return func(c *Config) { c.ServerHeader = header }
}

func WithAllowedHosts(hosts ...string) Option {
	return func(c *Config) { c.AllowedHosts = append([]string(nil), hosts...) }
}

func WithContentSecurityPolicy(policy string) Option {
	return func(c *Config) { c.ContentSecurityPolicy = policy }
}

// NewFast creates an app with benchmark-oriented defaults. Use this only behind
// a trusted edge or for controlled latency/RPS benchmarks. To avoid request-hot
// activity atomics, shutdown closes HTTP/1 connections immediately; use
// NewProduction when graceful completion of in-flight requests is required.
//
// WriteTimeout defaults to 0 here (unlike New/NewProduction's 30s): a non-zero
// WriteTimeout makes serveConn set a socket write deadline AND derive a fresh
// per-request context.Context via context.WithTimeout on every request, which
// costs real allocation, mutex, and GC overhead in the hot path. Pass
// WithWriteTimeout after NewFast's options to restore write deadlines and
// handler-visible cancellation if this app is exposed beyond a trusted edge.
func NewFast(opts ...Option) *App {
	all := append([]Option{WithMode(ModeFast), WithWriteTimeout(0), WithMaxConnections(0)}, opts...)
	return New(all...)
}

// NewProduction creates an app with production-safe protocol defaults while
// keeping the request hot path allocation-sensitive.
//
// "Production-safe protocol defaults" means exactly Config.Mode =
// ModeProduction: tighter protocol validation and the connection/timeout
// bounds ValidateSecurity checks for. Despite the name, NewProduction does
// NOT by itself add authentication, authorization, CSRF protection, rate
// limiting, or a Host allow-list (Config.AllowedHosts) — every one of those
// remains the application's responsibility to mount explicitly (mw/basicauth,
// mw/apikey, mw/session, mw/csrf, mw/ratelimiter, WithAllowedHosts, ...).
// Layering WithSecureByDefault(true) on top additionally hardens response
// headers and bounds every untrusted protocol dimension (buffer sizes,
// connection/body limits) — it still does not touch auth/CSRF/rate-limiting.
// Call app.ValidateSecurity() (or GET /_fh/compliance/findings if compliance
// endpoints are mounted) to see what's actually configured for a given app,
// and see docs/production-readiness.md for the full release-gate checklist.
func NewProduction(opts ...Option) *App {
	all := append([]Option{WithMode(ModeProduction)}, opts...)
	return New(all...)
}

// NewEnterprise creates an app with strict protocol validation, audit,
// reliability, redaction and compliance evidence endpoints enabled.
//
// The compliance/health/runtime endpoints this mounts (/_fh/compliance,
// /_fh/routes, /_fh/runtime, /_fh/config/safe, ...) expose security posture
// details including the full route table annotated with which routes lack
// auth. Pass fh.WithComplianceEndpointAuth(yourAuthMiddleware) as one of
// opts so these routes aren't reachable unauthenticated; omitting it logs a
// startup warning and surfaces a critical finding from ValidateSecurity.
func NewEnterprise(opts ...Option) *App {
	all := append([]Option{WithMode(ModeEnterprise), WithCompliance(ComplianceConfig{Enabled: true, Profile: ComplianceEnterprise, Strict: true, ExposeEndpoints: true})}, opts...)
	return New(all...)
}

var ErrAppAlreadyStarted = errors.New("fh: app has already been started")
var ErrRewrite = errors.New("fh: reroute rewritten request")

// ── App ────────────────────────────────────────────────────────────────────

// App is the top-level application object. Create with New().
type App struct {
	cfg             Config
	router          *Router
	refEngine       REFEngine // Runtime Execution Fabric engine (nil if not enabled)
	hooks           Hooks
	logger          Logger
	middleware      []HandlerFunc
	sem             chan struct{}
	listener        net.Listener
	activeConn      sync.WaitGroup
	closed          atomic.Bool
	draining        atomic.Bool
	connMu          sync.Mutex
	conns           map[net.Conn]*connState
	connectionsByIP map[string]int
	shutdownOnce    sync.Once
	shutdownDone    chan struct{}
	shutdownErr     error
	shutdownCtx     context.Context // guarded by contextMu
	started         atomic.Bool
	serveReady      chan struct{}
	buildMu         sync.Mutex
	groups          []*Group
	lastRoute       namedRoute
	errorCountsMu   sync.Mutex
	errorCounts     sync.Map // stable error code -> *atomic.Uint64
	errorCountSize  int
	errorOverflow   atomic.Uint64
	routeMetaMu     sync.RWMutex
	routeMeta       []RouteInfo
	healthMu        sync.RWMutex
	healthChecks    []*registeredHealthCheck
	healthSlots     chan struct{}
	openapi         OpenAPIConfig
	hasMiddleware   bool
	reliability     *Reliability
	audit           AuditSink
	staticRoots     []*os.Root
	drainingCh      chan struct{} // closed when draining starts, signals all connection contexts
	fastHTTP1       bool          // trusted ModeFast: omit graceful activity bookkeeping
	kernelMu        sync.RWMutex
	kernelRuntime   KernelRuntimeInfo
	kernelCloser    interface{ Close() error }
	kernelCounters  kernelCounters
	// preforkSupervisor is non-nil only in a ListenPrefork master process,
	// for the duration of that call, so Reload can reach the running
	// supervisor without threading it through every call site.
	preforkSupervisor     atomic.Pointer[preforkSupervisor]
	metrics               metricsTracker
	inFlightRequests      atomic.Int64
	bufferedRequestBytes  atomic.Int64
	bufferedResponseBytes atomic.Int64
	bodyBudgetRejections  atomic.Uint64
	trustedEdgeNets       []*net.IPNet // populated by the opt-in deployment gate before serving
	contextMu             sync.RWMutex
	baseContext           context.Context
	miraMu                sync.Mutex
	miraServers           []*mira.SecureServer
	miraShutdownOnce      sync.Once
	miraShutdownDone      chan struct{}
	http3Srv              atomic.Pointer[http3.Server]
	miraShutdownErr       error // guarded by miraMu
}

type connState struct {
	active atomic.Bool
	h2     *h2Conn
	// writeBufMu protects lifecycle changes to writeBuf (not ordinary request
	// assembly, which is serialized per HTTP/1 connection). In particular, a
	// large-response buffer may be replaced while diagnostics inspect state.
	writeBufMu sync.RWMutex
	// HTTP/1 requests on one connection are serialized. Keep the response
	// assembly buffer here instead of borrowing/returning a global pool item for
	// every request.
	writeBuf []byte
	ctx      *DefaultCtx
}

// New creates a new App with functional options. Call with zero options to use
// defaults. Example:
//
//	app := fh.New(
//	    fh.WithReadTimeout(5*time.Second),
//	    fh.WithWriteTimeout(10*time.Second),
//	    fh.WithDebug(true),
//	)
//
// New defaults to Config.Mode = ModeProduction, which only tightens protocol
// and connection-handling behavior (see NewProduction). It does not enable
// authentication, CSRF protection, rate limiting, or a Host allow-list, and
// it does not imply SecureByDefault — see WithSecureByDefault for what that
// separate, still application-scoped, opt-in adds.
func New(opts ...Option) *App {
	cfg := defaultConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	applySecureDefaults(&cfg)
	return buildApp(cfg)
}

// NewWithConfig creates a new App from a Config struct. Non-zero fields
// override defaults; nil handlers are replaced with built-in defaults. This
// is a convenience for users who prefer a single config object.
//
//	app := fh.NewWithConfig(fh.Config{
//	    ReadTimeout: 5 * time.Second,
//	    WriteTimeout: 10 * time.Second,
//	})
func NewWithConfig(cfg Config) *App {
	applySecureDefaults(&cfg)
	applyConfigDefaults(&cfg)
	return buildApp(cfg)
}

// applyConfigDefaults fills fields whose zero value means "not configured".
// Boolean fields are intentionally left untouched because false can be an
// explicit choice.
func applyConfigDefaults(cfg *Config) {
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = defaultConfig.ReadTimeout
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = defaultConfig.ReadHeaderTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultConfig.WriteTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultConfig.IdleTimeout
	}
	if cfg.ReadBufferSize <= 0 {
		cfg.ReadBufferSize = defaultConfig.ReadBufferSize
	}
	if cfg.WriteBufferSize <= 0 {
		cfg.WriteBufferSize = cfg.ReadBufferSize
	}
	if cfg.MaxRequestBodySize <= 0 {
		cfg.MaxRequestBodySize = defaultConfig.MaxRequestBodySize
	}
	if cfg.MaxHeaderListSize <= 0 {
		cfg.MaxHeaderListSize = defaultConfig.MaxHeaderListSize
	}
	if cfg.MaxHeaderCount <= 0 {
		cfg.MaxHeaderCount = defaultConfig.MaxHeaderCount
	}
	if cfg.MaxRequestLineSize <= 0 {
		cfg.MaxRequestLineSize = defaultConfig.MaxRequestLineSize
	}
	if cfg.MaxConcurrentStreams == 0 {
		cfg.MaxConcurrentStreams = defaultConfig.MaxConcurrentStreams
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = defaultConfig.MaxConnections
	}
	if cfg.Environment == "" {
		cfg.Environment = defaultConfig.Environment
	}
	if cfg.TLSHandshakeTimeout <= 0 {
		cfg.TLSHandshakeTimeout = defaultConfig.TLSHandshakeTimeout
	}
	if cfg.HTTP2IdleTimeout <= 0 {
		cfg.HTTP2IdleTimeout = defaultConfig.HTTP2IdleTimeout
	}
	if cfg.HTTP3IdleTimeout <= 0 {
		cfg.HTTP3IdleTimeout = defaultConfig.HTTP3IdleTimeout
	}
	if cfg.RequestBodyTimeout <= 0 {
		cfg.RequestBodyTimeout = defaultConfig.RequestBodyTimeout
	}
	if cfg.ResourceCheckInterval <= 0 && (cfg.MaxGoroutines > 0 || cfg.MaxHeapBytes > 0) {
		cfg.ResourceCheckInterval = defaultConfig.ResourceCheckInterval
	}
}

// buildApp constructs an *App from a fully resolved Config. It applies default
// handlers and initializes the app struct together with the reliability
// subsystem when enabled.
func buildApp(cfg Config) *App {
	if len(cfg.ServerHeader) > maxHeaderValueLength || !validHeaderValue(cfg.ServerHeader) {
		panic("fh: ServerHeader must be a valid HTTP header value no longer than 16 KiB")
	}
	if cfg.DeploymentSecurityGate != nil {
		gate := *cfg.DeploymentSecurityGate
		gate.TrustedProxyCIDRs = append([]string(nil), gate.TrustedProxyCIDRs...)
		cfg.DeploymentSecurityGate = &gate
	}
	if err := kernel.NormalizeConfig(&cfg.Kernel); err != nil {
		panic(err)
	}
	cfg.AllowedHosts = normalizeAllowedHosts(cfg.AllowedHosts)
	applySecureDefaults(&cfg)
	applyComplianceDefaults(&cfg)
	if cfg.MaxHeaderCount > maxServerHeaderCount {
		cfg.MaxHeaderCount = maxServerHeaderCount
	}
	if cfg.ErrorHandler == nil {
		cfg.ErrorHandler = defaultErrorHandler
	}
	if cfg.ErrorOptions.Environment == "" {
		cfg.ErrorOptions.Environment = cfg.Environment
	}
	if cfg.NotFoundHandler == nil {
		cfg.NotFoundHandler = defaultNotFoundHandler
	}
	if cfg.MethodNotAllowed == nil {
		cfg.MethodNotAllowed = defaultMethodNotAllowedHandler
	}
	if cfg.OptionsHandler == nil {
		cfg.OptionsHandler = defaultOptionsHandler
	}

	logger := cfg.Logger
	if logger == nil {
		logger = newSlogLogger()
	}

	prod := cfg.Mode == ModeProduction || cfg.Mode == ModeStrict || cfg.Mode == ModeEnterprise || cfg.Compliance.Enabled
	if prod {
		if cfg.ReadTimeout == 0 {
			logger.Warn("fh: ReadTimeout is 0 in production mode — server is vulnerable to slowloris attacks; set Config.ReadTimeout")
		}
		if cfg.WriteTimeout == 0 {
			logger.Warn("fh: WriteTimeout is 0 in production mode — responses may never complete; set Config.WriteTimeout")
		}
		if cfg.ReadHeaderTimeout == 0 {
			logger.Warn("fh: ReadHeaderTimeout is 0 in production mode — header reads are unbounded; set Config.ReadHeaderTimeout")
		}
	}

	app := &App{
		cfg:              cfg,
		router:           newRouter(),
		logger:           logger,
		conns:            make(map[net.Conn]*connState),
		connectionsByIP:  make(map[string]int),
		healthSlots:      make(chan struct{}, 32),
		shutdownDone:     make(chan struct{}),
		miraShutdownDone: make(chan struct{}),
		drainingCh:       make(chan struct{}),
		fastHTTP1:        cfg.Mode == ModeFast,
	}

	if cfg.Audit.Enabled {
		if cfg.Audit.Sink != nil {
			app.audit = cfg.Audit.Sink
		} else {
			sink, err := OpenFileAuditSink(cfg.Audit.FilePath)
			if err != nil {
				panic(err)
			}
			app.audit = sink
		}
	}

	if cfg.Reliability.Enabled {
		reliability, err := NewReliability(cfg.Reliability)
		if err != nil {
			panic(err)
		}
		app.reliability = reliability
	}

	if hm := defaultHardeningMiddleware(cfg); hm != nil {
		app.middleware = append([]HandlerFunc{hm}, app.middleware...)
	}

	if rg := defaultResourceGuardMiddlewareWithCounter(cfg, &app.inFlightRequests); rg != nil {
		app.middleware = append([]HandlerFunc{rg}, app.middleware...)
	}

	if !cfg.DisablePanicRecovery {
		app.middleware = append([]HandlerFunc{app.defaultRecoveryMiddleware()}, app.middleware...)
	}

	if cfg.Compliance.ExposeEndpoints {
		if len(cfg.Compliance.EndpointAuth) == 0 {
			app.Logger().Warn("fh: Compliance.ExposeEndpoints is enabled with no Compliance.EndpointAuth — no /_fh/* endpoints were mounted; set Config.Compliance.EndpointAuth or fh.WithComplianceEndpointAuth")
		} else {
			app.EnableComplianceEndpoints(cfg.Compliance.EndpointPrefix, cfg.Compliance.EndpointAuth...)
			app.EnableHealth(cfg.Compliance.EndpointPrefix, cfg.Compliance.EndpointAuth...)
			app.EnableRuntime(cfg.Compliance.EndpointPrefix, cfg.Compliance.EndpointAuth...)
		}
	}
	if cfg.Compliance.FailOnCritical && hasCritical(app.ValidateSecurity()) {
		panic("fh: critical compliance/security findings")
	}

	app.router.UnsafeParams = !cfg.SafeParams
	app.hasMiddleware = len(app.middleware) > 0 || app.reliability != nil

	if cfg.MaxConnections > 0 {
		app.sem = make(chan struct{}, cfg.MaxConnections)
	}

	return app
}

// ── Routing methods ────────────────────────────────────────────────────────

func (a *App) Add(method, path string, handlers ...HandlerFunc) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	if len(handlers) == 0 {
		panic("fh: route requires at least one handler")
	}
	for _, handler := range handlers {
		if handler == nil {
			panic("fh: nil route handler")
		}
	}
	routeHandler := a.chain(handlers)
	a.router.Add(method, path, routeHandler)
	a.registerRouteInfo(RouteInfo{
		Method:   strings.ToUpper(strings.TrimSpace(method)),
		Path:     normalizeRoutePath(strings.ToUpper(strings.TrimSpace(method)), path),
		Handlers: append([]HandlerFunc(nil), handlers...),
	})
	a.lastRoute = namedRoute{method: strings.ToUpper(strings.TrimSpace(method)), path: normalizeRoutePath(strings.ToUpper(strings.TrimSpace(method)), path)}
	return a
}

// Name names the most recently registered route, allowing fluent usage such
// as app.Get("/users/:id", handler).Name("users.show").
func (a *App) Name(name string) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	if a.lastRoute.method == "" {
		panic("fh: no route available to name")
	}
	a.router.Name(a.lastRoute.method, a.lastRoute.path, name)
	return a
}

// Tag attaches tags to the most recently registered route.
func (a *App) Tag(tags ...string) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	if a.lastRoute.method == "" {
		panic("fh: no route available to tag")
	}
	a.updateRouteInfo(a.lastRoute.method, a.lastRoute.path, func(r *RouteInfo) {
		r.Tags = append(r.Tags, tags...)
	})
	return a
}

// Meta attaches key-value metadata to the most recently registered route.
func (a *App) Meta(key string, val any) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	if a.lastRoute.method == "" {
		panic("fh: no route available to annotate metadata")
	}
	a.updateRouteInfo(a.lastRoute.method, a.lastRoute.path, func(r *RouteInfo) {
		if r.Meta == nil {
			r.Meta = make(map[string]any, 2)
		}
		r.Meta[key] = val
	})
	return a
}

// Mount mounts a sub-App onto a path prefix, registering all sub-routes, handlers, tags, and metadata.
func (a *App) Mount(prefix string, sub *App) *App {
	if sub == nil {
		return a
	}
	cleanPrefix := "/" + strings.Trim(prefix, "/")
	if cleanPrefix == "/" {
		cleanPrefix = ""
	}
	subRoutes := sub.Routes()

	for _, r := range subRoutes {
		fullPath := cleanPrefix + r.Path
		if len(r.Handlers) > 0 {
			a.Add(r.Method, fullPath, r.Handlers...)
		}
		if r.Name != "" {
			name := r.Name
			if cleanPrefix != "" {
				name = strings.TrimPrefix(cleanPrefix, "/") + "." + r.Name
			}
			a.Name(name)
		}
		if len(r.Tags) > 0 {
			a.Tag(r.Tags...)
		}
		if r.Meta != nil {
			for k, v := range r.Meta {
				a.Meta(k, v)
			}
		}
		if r.Security.AuthRequired || len(r.Security.Scopes) > 0 || len(r.Security.Roles) > 0 {
			a.WithRouteSecurity(r.Security)
		}
	}
	return a
}

// URL generates a URL path for a named route.
func (a *App) URL(name string, params ...map[string]string) (string, error) {
	return a.router.URL(name, params...)
}

// URLWithQuery builds a URL path for a named route and appends URL-encoded query parameters.
func (a *App) URLWithQuery(name string, params map[string]any, query map[string]any) (string, error) {
	return a.router.URLWithQuery(name, params, query)
}

// RouteTreeString returns an ASCII list representation of registered routes.
func (a *App) RouteTreeString() string {
	var sb strings.Builder
	sb.WriteString("fh Registered Routes:\n")
	routes := a.Routes()
	for _, r := range routes {
		sb.WriteString(fmt.Sprintf("  %-7s %s\n", r.Method, r.Path))
	}
	return sb.String()
}

func (a *App) Get(path string, handlers ...HandlerFunc) *App {
	return a.Add("GET", path, handlers...)
}

func (a *App) Post(path string, handlers ...HandlerFunc) *App {
	return a.Add("POST", path, handlers...)
}

func (a *App) Put(path string, handlers ...HandlerFunc) *App {
	return a.Add("PUT", path, handlers...)
}

func (a *App) Delete(path string, handlers ...HandlerFunc) *App {
	return a.Add("DELETE", path, handlers...)
}

func (a *App) Patch(path string, handlers ...HandlerFunc) *App {
	return a.Add("PATCH", path, handlers...)
}

func (a *App) Head(path string, handlers ...HandlerFunc) *App {
	return a.Add("HEAD", path, handlers...)
}

func (a *App) Options(path string, handlers ...HandlerFunc) *App {
	return a.Add("OPTIONS", path, handlers...)
}

func (a *App) Connect(path string, handlers ...HandlerFunc) *App {
	return a.Add("CONNECT", path, handlers...)
}
func (a *App) Trace(path string, handlers ...HandlerFunc) *App {
	return a.Add("TRACE", path, handlers...)
}
func (a *App) Query(path string, handlers ...HandlerFunc) *App {
	return a.Add("QUERY", path, handlers...)
}

// Search registers a SEARCH method route (RFC 5323, WebDAV, CalDAV searches).
func (a *App) Search(path string, handlers ...HandlerFunc) *App {
	return a.Add("SEARCH", path, handlers...)
}

// Purge registers a PURGE method route (common in CDN/cache invalidation APIs).
func (a *App) Purge(path string, handlers ...HandlerFunc) *App {
	return a.Add("PURGE", path, handlers...)
}

// Report registers a REPORT method route (WebDAV, CalDAV/CardDAV report queries).
func (a *App) Report(path string, handlers ...HandlerFunc) *App {
	return a.Add("REPORT", path, handlers...)
}

func (a *App) All(path string, handlers ...HandlerFunc) *App {
	for _, m := range []string{"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "CONNECT", "TRACE", "QUERY", "SEARCH", "PURGE", "REPORT"} {
		a.Add(m, path, handlers...)
	}
	return a
}

// Use registers global middleware (applied to all routes).
func (a *App) Use(handlers ...HandlerFunc) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.middleware = append(a.middleware, handlers...)
	a.hasMiddleware = true
	return a
}

// Group creates a route group with a shared prefix and optional middleware.
func (a *App) Group(prefix string, handlers ...HandlerFunc) *Group {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	g := &Group{app: a, prefix: prefix, middleware: handlers}
	a.groups = append(a.groups, g)
	return g
}

// REFEngine defines the interface for the Runtime Execution Fabric engine.
// Applications can inject their concrete *ref.Engine implementation here
// to decouple the fh framework from the ref package.
type REFEngine interface {
	// Capabilities returns the capability registry.
	Capabilities() any

	// Intents returns the intent registry.
	Intents() any

	// RegisterDefinition registers a type-erased intent.
	RegisterDefinition(def any) error

	// Compile builds execution plans for all registered intents.
	Compile() error

	// Dispatch executes an intent by invocation input.
	Dispatch(ctx context.Context, inv any) (any, error)

	// DispatchPreview evaluates an intent without committing effects.
	DispatchPreview(ctx context.Context, inv any) (any, error)

	// Plan returns the compiled execution plan for an intent name.
	Plan(name string) (any, bool)
}

// SetREF sets the Runtime Execution Fabric (REF) engine on the App.
func (a *App) SetREF(engine REFEngine) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.refEngine = engine
	return a
}

// REF returns the REF Engine, or nil if REF is not enabled.
func (a *App) REF() REFEngine {
	return a.refEngine
}

// ── Lifecycle hooks ────────────────────────────────────────────────────────

func (a *App) OnListen(fn HookFunc) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onListen = append(a.hooks.onListen, fn)
	return a
}

func (a *App) OnShutdown(fn HookFunc) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onShutdown = append(a.hooks.onShutdown, func(context.Context) error { return fn() })
	return a
}

// OnShutdownContext registers cleanup that can observe the shutdown deadline.
// Go cannot stop a callback that ignores context cancellation.
func (a *App) OnShutdownContext(fn func(context.Context) error) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onShutdown = append(a.hooks.onShutdown, fn)
	return a
}

func (a *App) OnConnect(fn func(net.Conn)) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onConnect = append(a.hooks.onConnect, fn)
	return a
}

func (a *App) OnClose(fn func(net.Conn)) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onClose = append(a.hooks.onClose, fn)
	return a
}

func (a *App) OnRoute(fn func(RouteInfo)) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onRoute = append(a.hooks.onRoute, fn)
	return a
}

func (a *App) OnError(fn func(error)) *App {
	a.buildMu.Lock()
	defer a.buildMu.Unlock()
	a.assertMutable()
	a.hooks.onError = append(a.hooks.onError, fn)
	return a
}

// ── Listen ─────────────────────────────────────────────────────────────────

func (a *App) Listen(addr string) error {
	return a.ListenContext(context.Background(), addr)
}

// ListenContext binds addr and serves until ctx is canceled. Cancellation
// initiates graceful shutdown and waits for the serving loop to exit.
func (a *App) ListenContext(ctx context.Context, addr string) error {
	if ctx == nil {
		return errors.New("fh: nil context")
	}
	if a.cfg.Kernel.Enabled {
		ready := make(chan struct{})
		a.buildMu.Lock()
		a.serveReady = ready
		a.buildMu.Unlock()
		done := make(chan error, 1)
		go func() { done <- a.listenKernel(addr, nil) }()
		select {
		case err := <-done:
			return err
		case <-ready:
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				_ = a.shutdownAfterServeContext()
				return <-done
			}
		case <-ctx.Done():
			select {
			case <-ready:
				_ = a.shutdownAfterServeContext()
				return <-done
			case err := <-done:
				return err
			}
		}
	}
	ln, err := listenTCP(addr)
	if err != nil {
		return err
	}
	return a.ServeContext(ctx, ln)
}

// ListenTLS serves HTTPS using the standard library TLS stack.
func (a *App) ListenTLS(addr, certFile, keyFile string) error {
	return a.ListenTLSContext(context.Background(), addr, certFile, keyFile)
}

// ListenTLSContext is the context-aware TLS counterpart to ListenContext.
func (a *App) ListenTLSContext(ctx context.Context, addr, certFile, keyFile string) error {
	if ctx == nil {
		return errors.New("fh: nil context")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}
	tlsConfig, err := a.prepareTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	if err != nil {
		return err
	}
	if a.cfg.Kernel.Enabled {
		ready := make(chan struct{})
		a.buildMu.Lock()
		a.serveReady = ready
		a.buildMu.Unlock()
		done := make(chan error, 1)
		go func() { done <- a.listenKernel(addr, tlsConfig) }()
		select {
		case err := <-done:
			return err
		case <-ready:
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				_ = a.shutdownAfterServeContext()
				return <-done
			}
		case <-ctx.Done():
			select {
			case <-ready:
				_ = a.shutdownAfterServeContext()
				return <-done
			case err := <-done:
				return err
			}
		}
	}
	ln, err := listenTCP(addr)
	if err != nil {
		return err
	}
	if a.cfg.EnableHTTP3 {
		if err := a.startHTTP3(ctx, addr, tlsConfig); err != nil {
			_ = ln.Close()
			return err
		}
	}
	return a.ServeContext(ctx, secureTLSListener{Listener: tls.NewListener(ln, tlsConfig)})
}

// ListenUnix serves HTTP over a Unix-domain socket. The socket path is
// removed when serving stops. Existing paths are never overwritten; net.Listen
// returns an error if the requested path is already occupied.
func (a *App) ListenUnix(path string) error {
	return a.ListenUnixContext(context.Background(), path)
}

// ListenUnixContext is the context-aware Unix-domain socket counterpart to
// ListenContext.
func (a *App) ListenUnixContext(ctx context.Context, path string) error {
	if ctx == nil {
		return errors.New("fh: nil context")
	}
	if path == "" {
		return errors.New("fh: empty Unix socket path")
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	return a.ServeContext(ctx, &unlinkListener{Listener: ln, path: path})
}

// Metrics returns a real-time snapshot of server runtime metrics.
func (a *App) Metrics() ServerMetrics {
	return a.metrics.snapshot()
}

// ServeTLS wraps ln with TLS and advertises HTTP/2 through ALPN when enabled.
func (a *App) ServeTLS(ln net.Listener, config *tls.Config) error {
	cfg, err := a.prepareTLSConfig(config)
	if err != nil {
		return err
	}
	return a.Serve(secureTLSListener{Listener: tls.NewListener(ln, cfg)})
}

func (a *App) prepareTLSConfig(config *tls.Config) (*tls.Config, error) {
	if config == nil {
		return nil, errors.New("nil TLS config")
	}
	cfg := config.Clone()
	if a.cfg.SecureByDefault {
		if cfg.MinVersion == 0 {
			cfg.MinVersion = tls.VersionTLS13
		}
		if cfg.MinVersion < tls.VersionTLS13 {
			return nil, errors.New("fh: SecureByDefault requires TLS 1.3 or newer")
		}
		if cfg.GetConfigForClient != nil {
			getConfig := cfg.GetConfigForClient
			cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				perClient, err := getConfig(hello)
				if err != nil || perClient == nil {
					return perClient, err
				}
				perClient = perClient.Clone()
				if perClient.MinVersion == 0 {
					perClient.MinVersion = tls.VersionTLS13
				}
				if perClient.MinVersion < tls.VersionTLS13 || (perClient.MaxVersion != 0 && perClient.MaxVersion < tls.VersionTLS13) {
					return nil, errors.New("fh: SecureByDefault requires TLS 1.3 or newer")
				}
				return perClient, nil
			}
		}
	}
	if err := validateTLSConfig(cfg); err != nil {
		return nil, err
	}
	if len(cfg.NextProtos) == 0 {
		if a.cfg.DisableHTTP2 {
			cfg.NextProtos = []string{"http/1.1"}
		} else {
			cfg.NextProtos = []string{"h2", "http/1.1"}
		}
	}
	return cfg, nil
}

// ListenWithGracefulShutdown starts the server and blocks until SIGINT or
// SIGTERM is received, then performs a graceful shutdown. If ShutdownTimeout
// is configured, the server will force-close remaining connections after that
// duration. Use OnShutdown to register cleanup hooks.
func (a *App) ListenWithGracefulShutdown(addr string) error {
	if a.cfg.Kernel.Enabled {
		return a.runWithSignal(func() error { return a.listenKernel(addr, nil) })
	}
	ln, err := listenTCP(addr)
	if err != nil {
		return err
	}
	return a.serveWithSignal(ln, a.Serve)
}

// ListenTLSWithGracefulShutdown is the TLS counterpart to
// ListenWithGracefulShutdown. It loads the certificate pair, negotiates HTTP/2
// through ALPN when enabled, and drains on SIGINT or SIGTERM.
func (a *App) ListenTLSWithGracefulShutdown(addr, certFile, keyFile string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}
	tlsConfig, err := a.prepareTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	if err != nil {
		return err
	}
	if a.cfg.Kernel.Enabled {
		return a.runWithSignal(func() error { return a.listenKernel(addr, tlsConfig) })
	}
	ln, err := listenTCP(addr)
	if err != nil {
		return err
	}
	return a.runWithSignal(func() error { return a.Serve(secureTLSListener{Listener: tls.NewListener(ln, tlsConfig)}) })
}

func (a *App) serveWithSignal(ln net.Listener, serve func(net.Listener) error) error {
	return a.runWithSignal(func() error { return serve(ln) })
}

func (a *App) runWithSignal(serve func() error) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		a.logger.Info("signal received, starting graceful shutdown")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), a.effectiveShutdownTimeout())
		defer cancel()
		if err := a.ShutdownWithContext(shutdownCtx); err != nil {
			a.logger.Error("graceful shutdown error", "error", err)
		}
	}()
	return serve()
}

// effectiveShutdownTimeout returns the configured shutdown timeout or a default
// of 30 seconds when Shutdown() is called without an explicit timeout via the
// ListenWithGracefulShutdown flow. It is only used internally.
func (a *App) effectiveShutdownTimeout() time.Duration {
	if a.cfg.ShutdownTimeout > 0 {
		return a.cfg.ShutdownTimeout
	}
	return 30 * time.Second
}

func (a *App) Serve(ln net.Listener) error {
	return a.ServeContext(context.Background(), ln)
}

// ServeContext serves ln until it is closed, the application shuts down, or
// ctx is canceled. Cancellation initiates the same graceful shutdown path as
// ShutdownWithContext, making it suitable for signal-aware process managers
// and embedded servers. The context is not used as a per-request deadline.
func (a *App) ServeContext(ctx context.Context, ln net.Listener) error {
	if ln == nil {
		return errors.New("fh: nil listener")
	}
	if ctx == nil {
		return errors.New("fh: nil context")
	}
	_, tlsEnabled := ln.(secureTLSListener)
	if err := a.startServing(ln, tlsEnabled); err != nil {
		return err
	}
	serveDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = a.shutdownAfterServeContext()
		case <-serveDone:
		}
	}()
	defer close(serveDone)
	a.printStartupBanner(ln)
	a.logger.Info("listening", "addr", ln.Addr(), "transport", "standard")

	var acceptErr error
	var tempDelay time.Duration
acceptLoop:
	for {
		conn, err := ln.Accept()
		if err != nil {
			if a.closed.Load() {
				break
			}
			if isTemporaryAcceptError(err) {
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
				}
				if maxDelay := 1 * time.Second; tempDelay > maxDelay {
					tempDelay = maxDelay
				}
				a.logger.Warn("temporary accept error", "error", err, "retry_in", tempDelay)
				select {
				case <-time.After(tempDelay):
					continue
				case <-ctx.Done():
					acceptErr = ctx.Err()
					_ = a.beginShutdown()
					break acceptLoop
				}
			}
			acceptErr = err
			_ = a.beginShutdown()
			break
		}
		tempDelay = 0
		a.acceptConnection(conn)
	}

	a.finishServing()
	return normalizeServeError(acceptErr, a.closed.Load())
}

// isTemporaryAcceptError reports whether err is a transient network or resource
// exhaustion error (e.g., timeout, EMFILE, ENFILE, ECONNABORTED) that a brief
// backoff can ride out, avoiding fatal termination of the server listener.
func isTemporaryAcceptError(e error) bool {
	if e == nil {
		return false
	}
	var ne net.Error
	if errors.As(e, &ne) && ne.Timeout() {
		return true
	}
	return errors.Is(e, syscall.EMFILE) ||
		errors.Is(e, syscall.ENFILE) ||
		errors.Is(e, syscall.ECONNABORTED) ||
		errors.Is(e, syscall.ECONNRESET) ||
		errors.Is(e, syscall.EINTR) ||
		errors.Is(e, syscall.ENOBUFS)
}

// shutdownAfterServeContext turns serving-context cancellation into a fresh
// graceful-shutdown budget. Passing the canceled serving context directly to
// ShutdownWithContext would force-close active requests immediately.
func (a *App) shutdownAfterServeContext() error {
	ctx, cancel := context.WithTimeout(context.Background(), a.effectiveShutdownTimeout())
	defer cancel()
	return a.ShutdownWithContext(ctx)
}

func (a *App) assertMutable() {
	if a.started.Load() {
		panic(ErrAppAlreadyStarted)
	}
}

func peerIPKey(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	if tcp, ok := addr.(*net.TCPAddr); ok && tcp.IP != nil {
		return tcp.IP.String()
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return addr.String()
	}
	return strings.Trim(host, "[]")
}

func (a *App) reservePeer(addr net.Addr) (string, bool) {
	if a.cfg.MaxConnectionsPerIP <= 0 {
		return "", true
	}
	key := peerIPKey(addr)
	if key == "" {
		return "", true
	}
	a.connMu.Lock()
	defer a.connMu.Unlock()
	if a.connectionsByIP[key] >= a.cfg.MaxConnectionsPerIP {
		return key, false
	}
	a.connectionsByIP[key]++
	return key, true
}

func (a *App) releasePeer(key string) {
	if key == "" {
		return
	}
	a.connMu.Lock()
	defer a.connMu.Unlock()
	if a.connectionsByIP[key] <= 1 {
		delete(a.connectionsByIP, key)
		return
	}
	a.connectionsByIP[key]--
}

func (a *App) Shutdown() error {
	if a.cfg.ShutdownTimeout > 0 {
		return a.ShutdownWithTimeout(a.cfg.ShutdownTimeout)
	}
	err := a.beginShutdown()
	a.activeConn.Wait()
	return errors.Join(err, a.runShutdownHooks(context.Background()))
}

func (a *App) ShutdownWithTimeout(d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return a.ShutdownWithContext(ctx)
}

func (a *App) ShutdownWithContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("fh: nil context")
	}
	a.contextMu.Lock()
	a.shutdownCtx = ctx
	a.contextMu.Unlock()
	beginErr := a.beginShutdown()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { recover() }()
		a.activeConn.Wait()
	}()
	select {
	case <-done:
		return errors.Join(beginErr, a.runShutdownHooks(ctx))
	case <-ctx.Done():
		a.closeAllConnections()
		return errors.Join(beginErr, ctx.Err())
	}
}

func (a *App) beginShutdown() error {
	a.closed.Store(true)
	a.draining.Store(true)
	// Signal all connection contexts that draining has started.
	// Safe to close multiple times — subsequent closes are recovered.
	func() {
		defer func() { recover() }()
		close(a.drainingCh)
	}()
	var err error
	a.miraShutdownOnce.Do(func() {
		a.miraMu.Lock()
		if a.miraShutdownDone == nil {
			a.miraShutdownDone = make(chan struct{})
		}
		miraServers := append([]*mira.SecureServer(nil), a.miraServers...)
		a.miraServers = nil
		a.miraMu.Unlock()
		if len(miraServers) == 0 {
			close(a.miraShutdownDone)
			return
		}
		go func() {
			var closeErr error
			for _, server := range miraServers {
				closeErr = errors.Join(closeErr, server.Close())
			}
			a.miraMu.Lock()
			a.miraShutdownErr = closeErr
			a.miraMu.Unlock()
			close(a.miraShutdownDone)
		}()
	})
	a.connMu.Lock()
	listener := a.listener
	a.connMu.Unlock()
	if listener != nil {
		err = listener.Close()
	}
	a.kernelMu.RLock()
	kernelCloser := a.kernelCloser
	a.kernelMu.RUnlock()
	if kernelCloser != nil {
		if closeErr := kernelCloser.Close(); err == nil {
			err = closeErr
		}
	}
	var h2conns []*h2Conn
	a.connMu.Lock()
	for conn, state := range a.conns {
		if state.h2 != nil {
			h2conns = append(h2conns, state.h2)
		} else if !state.active.Load() {
			_ = conn.Close()
		}
	}
	a.connMu.Unlock()
	for _, h2c := range h2conns {
		h2c.startDrain()
	}
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func (a *App) closeAllConnections() {
	a.connMu.Lock()
	for conn := range a.conns {
		_ = conn.Close()
	}
	a.connMu.Unlock()
}

func (a *App) runShutdownHooks(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.shutdownOnce.Do(func() {
		go func() {
			defer close(a.shutdownDone)
			var errs []error
			select {
			case <-a.miraShutdownDone:
				a.miraMu.Lock()
				errs = append(errs, a.miraShutdownErr)
				a.miraMu.Unlock()
			case <-ctx.Done():
				errs = append(errs, ctx.Err())
			}
			for _, root := range a.staticRoots {
				if err := root.Close(); err != nil {
					a.logger.Error("static root shutdown error", "error", err)
					errs = append(errs, err)
				}
			}
			if a.audit != nil {
				if closer, ok := a.audit.(AuditSinkCloser); ok {
					if err := closer.Close(); err != nil {
						a.logger.Error("audit shutdown error", "error", err)
						errs = append(errs, err)
					}
				}
			}
			if a.reliability != nil {
				if err := a.reliability.Close(); err != nil {
					a.logger.Error("reliability shutdown error", "error", err)
					errs = append(errs, err)
				}
			}
			for _, fn := range a.hooks.onShutdown {
				if err := invokeShutdownHook(ctx, fn); err != nil {
					a.logger.Error("shutdown hook error", "error", err)
					errs = append(errs, err)
				}
			}
			if a.cfg.SharedState != nil {
				if err := a.cfg.SharedState.Close(); err != nil {
					a.logger.Error("shared state shutdown error", "error", err)
					errs = append(errs, err)
				}
			}
			a.shutdownErr = errors.Join(errs...)
		}()
	})
	select {
	case <-a.shutdownDone:
		return a.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func invokeShutdownHook(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("shutdown hook panic: %v", r)
		}
	}()
	return fn(ctx)
}

func (a *App) setH2Conn(conn net.Conn, h2c *h2Conn) {
	a.connMu.Lock()
	if state := a.conns[conn]; state != nil {
		state.active.Store(true)
		state.h2 = h2c
	}
	a.connMu.Unlock()
}

// ── Connection handler ─────────────────────────────────────────────────────

func (a *App) serveConn(conn net.Conn, peerIP string) {
	defer func() {
		if r := recover(); r != nil {
			args := []any{"panic", "connection hook panic"}
			if a.cfg.Debug || a.cfg.ErrorOptions.LogInternal {
				args = append(args, "detail", RedactSecrets(fmt.Sprint(r)), "stack", RedactSecrets(string(debug.Stack())))
			}
			a.logger.Error("connection hook panic", args...)
		}
		conn.Close()
		a.connMu.Lock()
		delete(a.conns, conn)
		a.connMu.Unlock()
		for _, fn := range a.hooks.onClose {
			func() {
				defer func() {
					if r := recover(); r != nil {
						args := []any{"panic", "close hook panic"}
						if a.cfg.Debug || a.cfg.ErrorOptions.LogInternal {
							args = append(args, "detail", RedactSecrets(fmt.Sprint(r)))
						}
						a.logger.Error("close hook panic", args...)
					}
				}()
				fn(conn)
			}()
		}
		if a.sem != nil {
			<-a.sem
		}
		a.releasePeer(peerIP)
		a.kernelCounters.active.Add(^uint64(0))
		a.metrics.activeConns.Add(-1)
		a.activeConn.Done()
	}()

	a.metrics.activeConns.Add(1)

	// Connection-level context: cancelled when the TCP connection terminates
	// (client disconnect, idle close, or I/O error). Per-request contexts are
	// derived from this so that handlers see cancellation on connection death.
	a.contextMu.RLock()
	connBase := a.baseContext
	a.contextMu.RUnlock()
	if connBase == nil {
		connBase = context.Background()
	}
	if a.cfg.ConnContext != nil {
		if derived := a.cfg.ConnContext(connBase, conn); derived != nil {
			connBase = derived
		}
	}
	connCtx, connCancel := context.WithCancel(connBase)
	defer connCancel()

	for _, fn := range a.hooks.onConnect {
		fn(conn)
	}
	a.connMu.Lock()
	state := a.conns[conn]
	a.connMu.Unlock()
	if tc, ok := conn.(*tls.Conn); ok && !a.cfg.DisableHTTP2 {
		if a.cfg.TLSHandshakeTimeout > 0 {
			_ = tc.SetDeadline(time.Now().Add(a.cfg.TLSHandshakeTimeout))
		}
		if err := tc.Handshake(); err != nil {
			if !isExpectedConnErr(err) {
				a.emitError(err)
			}
			return
		}
		_ = tc.SetDeadline(time.Time{})
		tlsState := tc.ConnectionState()
		connCtx = WithTLSState(connCtx, tlsState)
		if tlsState.NegotiatedProtocol == "h2" {
			// RFC 9113 §9.1: TLS 1.2 or higher required for HTTP/2
			if tlsState.Version < tls.VersionTLS12 {
				a.emitError(errors.New("http2: TLS version 1.2 or higher required"))
				return
			}
			h2c := newH2Conn(a, conn, connCtx)
			a.setH2Conn(conn, h2c)
			h2c.serve(nil, false)
			return
		}
	} else if tc, ok := conn.(*tls.Conn); ok {
		// HTTP/2 may be disabled, but TLS state (especially verified client
		// certificates) must still be visible to HTTP/1 middleware.
		if a.cfg.TLSHandshakeTimeout > 0 {
			_ = tc.SetDeadline(time.Now().Add(a.cfg.TLSHandshakeTimeout))
		}
		if err := tc.Handshake(); err != nil {
			if !isExpectedConnErr(err) {
				a.emitError(err)
			}
			return
		}
		_ = tc.SetDeadline(time.Time{})
		connCtx = WithTLSState(connCtx, tc.ConnectionState())
	}

	rawBuf := getBuf(a.cfg.ReadBufferSize)
	defer putBuf(rawBuf)
	buf := *rawBuf

	accumulated := buf[:0]
	readDeadlineArmed := false
	var reservedBodyBytes int64
	defer func() { a.releaseBufferedBody(reservedBodyBytes) }()

	for {
		var requestStart time.Time
		headerBudget := a.cfg.ReadHeaderTimeout
		if a.fastHTTP1 {
			// NewFast is intended for trusted benchmark/edge deployments. The
			// standard profile keeps this deadline as a slowloris defense, but
			// applying it to every keep-alive request adds a socket deadline
			// operation that does not exist in the unbounded fast profile.
			headerBudget = 0
		}
		if headerBudget <= 0 {
			headerBudget = a.cfg.ReadTimeout
			if a.fastHTTP1 {
				headerBudget = 0
			}
		}
		if len(accumulated) > 0 && headerBudget > 0 {
			requestStart = time.Now()
			if err := conn.SetReadDeadline(requestStart.Add(headerBudget)); err != nil {
				return
			}
			readDeadlineArmed = true
		} else if !a.fastHTTP1 && len(accumulated) == 0 && a.cfg.IdleTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(a.cfg.IdleTimeout)); err != nil {
				return
			}
			readDeadlineArmed = true
		} else if readDeadlineArmed {
			if err := conn.SetReadDeadline(time.Time{}); err != nil {
				return
			}
			readDeadlineArmed = false
		}

		headEnd := findHeaderEnd(accumulated)
		for headEnd < 0 {
			if len(accumulated) == cap(buf) {
				maxHead := a.cfg.MaxRequestLineSize + a.cfg.MaxHeaderListSize + 4
				if maxHead <= 4 || len(accumulated) >= maxHead {
					a.writeRawHTTPStatus(conn, StatusRequestHeaderFieldsTooLarge)
					return
				}
				newCap := cap(buf) * 2
				if newCap > maxHead {
					newCap = maxHead
				}
				grown := make([]byte, len(accumulated), newCap)
				copy(grown, accumulated)
				buf = grown[:cap(grown)]
				accumulated = buf[:len(grown)]
			}

			n, err := conn.Read(buf[len(accumulated):cap(buf)])
			if n > 0 {
				accumulated = buf[:len(accumulated)+n]
				if requestStart.IsZero() && headerBudget > 0 {
					requestStart = time.Now()
					if deadlineErr := conn.SetReadDeadline(requestStart.Add(headerBudget)); deadlineErr != nil {
						return
					}
					readDeadlineArmed = true
				}
			}
			if err != nil {
				if isTimeoutErr(err) && !a.closed.Load() {
					a.writeRawHTTPStatus(conn, StatusRequestTimeout)
				} else if err != io.EOF && !isExpectedConnErr(err) {
					a.emitError(err)
				}
				return
			}

			if !a.cfg.DisableHTTP2 && !a.cfg.DisableH2C && len(accumulated) <= len(h2ClientPreface) && bytes.Equal(accumulated, h2ClientPreface[:len(accumulated)]) {
				if len(accumulated) < len(h2ClientPreface) {
					continue
				}
				h2c := newH2Conn(a, conn, connCtx)
				a.setH2Conn(conn, h2c)
				_ = conn.SetReadDeadline(time.Time{})
				h2c.serve(nil, true)
				return
			}
			if !a.cfg.DisableHTTP2 && !a.cfg.DisableH2C && len(accumulated) > len(h2ClientPreface) && bytes.Equal(accumulated[:len(h2ClientPreface)], h2ClientPreface) {
				h2c := newH2Conn(a, conn, connCtx)
				a.setH2Conn(conn, h2c)
				_ = conn.SetReadDeadline(time.Time{})
				h2c.serve(accumulated[len(h2ClientPreface):], true)
				return
			}
			headEnd = findHeaderEnd(accumulated)
		}
		if state != nil && !a.fastHTTP1 {
			state.active.Store(true)
		}

		// ── Parse request head ────────────────────────────────────────
		ctx := acquireHTTP1Ctx(conn, a, state)

		consumed, err := parseRequestLine(accumulated, &ctx.Header, a.cfg.MaxRequestLineSize)
		if err != nil {
			releaseCtx(ctx)
			if errors.Is(err, ErrRequestLineTooLarge) {
				a.writeRawHTTPStatus(conn, StatusRequestHeaderFieldsTooLarge)
			} else {
				var httpErr *HTTPError
				if errors.As(err, &httpErr) && httpErr.Status == 505 {
					a.writeRawHTTPStatus(conn, StatusHTTPVersionNotSupported)
				} else {
					a.writeRawHTTPStatus(conn, StatusBadRequest)
				}
			}
			return
		}
		if a.cfg.MaxHeaderListSize > 0 && headEnd+4-consumed > a.cfg.MaxHeaderListSize {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusRequestHeaderFieldsTooLarge)
			return
		}

		_, err = parseHeadersLimit(accumulated[consumed:headEnd+4], &ctx.Header, a.cfg.MaxHeaderCount)
		if err != nil {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusBadRequest)
			return
		}
		if ctx.Header.UnsupportedTransferEncoding {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusBadRequest)
			return
		}
		if ctx.Header.Chunked && ctx.Header.HasContentLength {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusBadRequest)
			return
		}
		if ctx.Header.HasContentLength && ctx.Header.ContentLength < 0 {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusBadRequest)
			return
		}
		// The allow-list check does not retain the host. Reuse the immutable
		// request bytes as a temporary string view instead of allocating a copy.
		if !allowedHost(b2s(ctx.Header.Host), a.cfg.AllowedHosts) {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusBadRequest)
			return
		}
		// The request buffer stays alive until the handler completes, so zero-copy request state can
		// preserve OriginalURL without copying bytes on every request. Rewrite assigns
		// Header.URI to a separate target slice, leaving originalURI intact.
		origTarget := ctx.Header.RequestTarget
		if len(origTarget) == 0 {
			origTarget = ctx.Header.URI
		}
		if a.cfg.SafeParams {
			ctx.originalURI = append(ctx.originalURI[:0], origTarget...)
		} else {
			ctx.originalURI = origTarget
		}
		if ctx.Header.ContentLength > a.cfg.MaxRequestBodySize {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusPayloadTooLarge)
			return
		}
		if (!a.cfg.StreamRequestBody || hasUpgradeH2C(ctx)) && !ctx.Header.Chunked && ctx.Header.ContentLength > 0 {
			if !a.reserveBufferedBody(int64(ctx.Header.ContentLength)) {
				releaseCtx(ctx)
				a.writeRawHTTPStatus(conn, StatusServiceUnavailable)
				return
			}
			reservedBodyBytes += int64(ctx.Header.ContentLength)
		}
		if a.cfg.RequestHeadHandler != nil {
			headCtx := connCtx
			cancelHead := func() {}
			if a.cfg.HandlerTimeout > 0 {
				headCtx, cancelHead = context.WithTimeout(connCtx, a.cfg.HandlerTimeout)
			}
			ctx.SetContext(headCtx)
			if a.cfg.WriteTimeout > 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(a.cfg.WriteTimeout))
			}
			keepAlive := ctx.Header.KeepAlive
			ctx.Header.KeepAlive = false // an early response must close because the body remains unread
			accepted := a.runRequestHeadHandler(ctx)
			cancelHead()
			if !accepted {
				releaseCtx(ctx)
				return
			}
			ctx.Header.KeepAlive = keepAlive
		}

		// h2c upgrade: HTTP/1.1 Upgrade: h2c, Connection: Upgrade, HTTP2-Settings
		if !a.cfg.DisableHTTP2 && hasUpgradeH2C(ctx) {
			if a.cfg.DisableH2C {
				releaseCtx(ctx)
				a.writeRawHTTPStatus(conn, StatusBadRequest)
				return
			}
			leftover, bodyErr := readH2CUpgradeBody(conn, ctx, accumulated, headEnd+4, a.cfg.MaxRequestBodySize, a.cfg.RequestBodyTimeout, func(n int) bool {
				if !a.reserveBufferedBody(int64(n)) {
					return false
				}
				reservedBodyBytes += int64(n)
				return true
			})
			if bodyErr != nil {
				releaseCtx(ctx)
				if errors.Is(bodyErr, ErrBodyTooLarge) {
					a.writeRawHTTPStatus(conn, StatusPayloadTooLarge)
				} else if errors.Is(bodyErr, ErrBufferedBodyBudget) {
					a.writeRawHTTPStatus(conn, StatusServiceUnavailable)
				} else {
					a.writeRawHTTPStatus(conn, StatusBadRequest)
				}
				return
			}
			h2c := newH2Conn(a, conn, connCtx)
			if err := h2c.prepareUpgrade(ctx); err != nil {
				releaseCtx(ctx)
				a.writeRawHTTPStatus(conn, StatusBadRequest)
				return
			}
			upgrade := []byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n")
			if err := writeAll(conn, upgrade); err != nil {
				releaseCtx(ctx)
				return
			}
			// Clear the read deadline set during HTTP/1.1 header parsing.
			// HTTP/2 manages its own deadlines.
			_ = conn.SetReadDeadline(time.Time{})
			// Pass any data read beyond the HTTP/1.1 headers (e.g. the start
			// of the HTTP/2 client preface) so it is not lost.
			a.setH2Conn(conn, h2c)
			releaseCtx(ctx)
			h2c.serve(leftover, false)
			return
		}

		expect := trimOWS(ctx.Header.Expect)
		if len(expect) > 0 {
			if !strEqFold(expect, "100-continue") || (!ctx.Header.Chunked && ctx.Header.ContentLength == 0) {
				releaseCtx(ctx)
				a.writeRawHTTPStatus(conn, StatusExpectationFailed)
				return
			}
			if err := writeAll(conn, []byte("HTTP/1.1 100 Continue\r\n\r\n")); err != nil {
				releaseCtx(ctx)
				return
			}
		}
		bodyStart := headEnd + 4
		bodyLen := ctx.Header.ContentLength
		if bodyLen > int(^uint(0)>>1)-bodyStart {
			releaseCtx(ctx)
			a.writeRawHTTPStatus(conn, StatusPayloadTooLarge)
			return
		}
		var nextData []byte
		chunkedBody := ctx.Header.Chunked
		var streamedBody *requestBodyStream
		bodyBudget := a.cfg.RequestBodyTimeout
		if a.fastHTTP1 {
			bodyBudget = 0
		}
		if bodyBudget <= 0 {
			bodyBudget = a.cfg.ReadTimeout
			if a.fastHTTP1 {
				bodyBudget = 0
			}
		}
		if (chunkedBody || bodyLen > 0) && bodyBudget > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(bodyBudget)); err != nil {
				releaseCtx(ctx)
				return
			}
			readDeadlineArmed = true
		}

		if a.cfg.StreamRequestBody && (chunkedBody || bodyLen > 0) {
			streamedBody = newRequestBodyStream(conn, accumulated[bodyStart:], bodyLen, chunkedBody, a.cfg.MaxRequestBodySize, a.cfg.MaxHeaderListSize)
			ctx.requestBodyStream = streamedBody
		} else if chunkedBody {
			body, leftover, trailers, readErr := readChunkedBodyWithLimits(conn, accumulated[bodyStart:], a.cfg.MaxRequestBodySize, a.cfg.MaxHeaderListSize, bodyBudget, func(n int) bool {
				if !a.reserveBufferedBody(int64(n)) {
					return false
				}
				reservedBodyBytes += int64(n)
				return true
			})
			if readErr != nil {
				releaseCtx(ctx)
				if isTimeoutErr(readErr) {
					a.writeRawHTTPStatus(conn, StatusRequestTimeout)
				} else if errors.Is(readErr, ErrBodyTooLarge) {
					a.writeRawHTTPStatus(conn, StatusPayloadTooLarge)
				} else if errors.Is(readErr, ErrBufferedBodyBudget) {
					a.writeRawHTTPStatus(conn, StatusServiceUnavailable)
				} else {
					a.writeRawHTTPStatus(conn, StatusBadRequest)
				}
				return
			}
			ctx.body, ctx.trailers, nextData = body, trailers, leftover
		} else if bodyLen > 0 {
			messageEnd := bodyStart + bodyLen
			if messageEnd <= cap(buf) {
				for len(accumulated) < messageEnd {
					n, err := conn.Read(buf[len(accumulated):cap(buf)])
					if n > 0 {
						accumulated = buf[:len(accumulated)+n]
					}
					if err != nil {
						if len(accumulated) >= messageEnd {
							break
						}
						if isTimeoutErr(err) && !a.closed.Load() {
							a.writeRawHTTPStatus(conn, StatusRequestTimeout)
						} else if err != io.EOF && !isExpectedConnErr(err) {
							a.emitError(err)
						}
						releaseCtx(ctx)
						return
					}
				}
				ctx.body = accumulated[bodyStart:messageEnd]
			} else {
				grown := make([]byte, messageEnd)
				copy(grown, accumulated)
				if len(accumulated) < messageEnd {
					if _, err := io.ReadFull(conn, grown[len(accumulated):]); err != nil {
						releaseCtx(ctx)
						if isTimeoutErr(err) && !a.closed.Load() {
							a.writeRawHTTPStatus(conn, StatusRequestTimeout)
						}
						return
					}
				}
				buf = grown
				accumulated = grown
				ctx.body = grown[bodyStart:messageEnd]
			}
		}
		if streamedBody == nil && chunkedBody {
			ctx.upgradeBuffered = nextData
		} else if streamedBody == nil {
			nextStart := bodyStart + bodyLen
			if nextStart < len(accumulated) {
				ctx.upgradeBuffered = accumulated[nextStart:]
			}
		}
		if !a.fastHTTP1 && a.draining.Load() {
			ctx.Header.KeepAlive = false
		}

		if a.cfg.WriteTimeout > 0 {
			if err := conn.SetWriteDeadline(time.Now().Add(a.cfg.WriteTimeout)); err != nil {
				releaseCtx(ctx)
				return
			}
		}

		if len(ctx.Header.Method) == 4 && ctx.Header.Method[0] == 'H' && ctx.Header.Method[1] == 'E' && ctx.Header.Method[2] == 'A' && ctx.Header.Method[3] == 'D' {
			ctx.flags |= ctxFlagHEAD
		}

		// Derive a per-request context only when it adds observable value. In the
		// default request path there is no per-request timeout, so reusing the
		// connection context avoids context.WithCancel allocation/work on every
		// request while still cancelling handlers on connection shutdown.
		if a.cfg.HandlerTimeout == 0 {
			ctx.SetContext(connCtx)
			a.dispatch(ctx)
		} else {
			reqCtx, reqCancel := context.WithTimeout(connCtx, a.cfg.HandlerTimeout)
			ctx.SetContext(reqCtx)
			a.dispatch(ctx)
			reqCancel()
		}
		if streamedBody != nil {
			if !streamedBody.done {
				var bodyReader io.Reader = streamedBody
				if ctx.requestBodyLimit != nil {
					bodyReader = ctx.requestBodyLimit
				}
				if _, drainErr := io.Copy(io.Discard, bodyReader); drainErr != nil {
					ctx.forceClose = true
				}
			}
			nextData, ctx.trailers, _ = streamedBody.finish()
			ctx.upgradeBuffered = nextData
			if streamedBody.err != nil || RequestBodyLimitError(ctx) != nil {
				ctx.forceClose = true
			}
		}
		keepAlive := ctx.Header.KeepAlive && !ctx.forceClose && !ctx.upgraded && !a.cfg.DisableKeepAlive
		if keepAlive && !a.fastHTTP1 {
			keepAlive = !a.draining.Load()
		}
		upgraded := ctx.upgraded

		releaseCtx(ctx)
		a.releaseBufferedBody(reservedBodyBytes)
		reservedBodyBytes = 0

		if upgraded || !keepAlive {
			return
		}

		// A keep-alive connection's response buffer (state.writeBuf) is never
		// returned to the shared bytesPool — it is reused directly across every
		// request on this connection to avoid a sync.Pool round trip (see the
		// writeBufPooled comment on DefaultCtx). That means a single very large
		// response (a big JSON dump, an echoed upload) permanently inflates the
		// backing array, and that oversized buffer then sits allocated for the
		// remaining idle lifetime of the connection, and is reused for every
		// small response after it. Drop it back to a small buffer once it grows
		// past the same ceiling putBytes uses for the shared pool, so idle
		// keep-alive connections don't each pin a multi-MB buffer.
		if state != nil {
			state.writeBufMu.Lock()
		}
		if state != nil && cap(state.writeBuf) > maxPooledBytesCap {
			state.writeBuf = make([]byte, 0, 4096)
		}
		if state != nil {
			state.writeBufMu.Unlock()
		}

		// The read buffer grows (via make, not the pool) to fit an oversized
		// request line/header block or a body larger than the pooled size class.
		// That grown array is otherwise carried for the rest of this keep-alive
		// connection's life, including idle time between requests. Once any
		// pending pipelined bytes still fit in the original pooled-sized buffer,
		// drop back down to it instead of pinning the oversized one.
		if cap(buf) > cap(*rawBuf) {
			var leftoverLen int
			if chunkedBody {
				leftoverLen = len(nextData)
			} else if nextStart := bodyStart + bodyLen; nextStart < len(accumulated) {
				leftoverLen = len(accumulated) - nextStart
			}
			if leftoverLen <= cap(*rawBuf) {
				buf = *rawBuf
			}
		}

		if chunkedBody {
			if len(nextData) > cap(buf) {
				buf = make([]byte, len(nextData))
			}
			copy(buf, nextData)
			accumulated = buf[:len(nextData)]
		} else {
			nextStart := bodyStart + bodyLen
			if nextStart < len(accumulated) {
				copy(buf, accumulated[nextStart:])
				accumulated = buf[:len(accumulated)-nextStart]
			} else {
				accumulated = buf[:0]
			}
		}
		if state != nil && !a.fastHTTP1 {
			state.active.Store(false)
		}
	}
}

func (a *App) runRequestHeadHandler(ctx *DefaultCtx) (accepted bool) {
	defer func() {
		if r := recover(); r != nil {
			if !ctx.responded {
				a.handleError(ctx, NewPanicError(r))
			} else {
				abortFailedResponse(ctx)
				a.logger.Error("request head handler panicked after response", "panic", RedactSecrets(fmt.Sprint(r)))
			}
			accepted = false
		}
	}()
	if !allowedHost(ctx.Hostname(), a.cfg.AllowedHosts) {
		a.handleError(ctx, NewHTTPError(StatusBadRequest, "HOST_NOT_ALLOWED", "Request host is not allowed"))
		return false
	}
	ctx.params = ctx.params[:0]
	path := ctx.path()
	if a.router != nil {
		handler := a.router.FindBytes(ctx.Header.Method, path, &ctx.params)
		if handler == nil && bytesEqualFold(ctx.Header.Method, MethodHEADBytes) {
			ctx.params = ctx.params[:0]
			_ = a.router.FindBytes(MethodGETBytes, path, &ctx.params)
		}
	}
	err := a.cfg.RequestHeadHandler(ctx)
	if err != nil && !ctx.responded {
		a.handleError(ctx, err)
	}
	return err == nil && !ctx.responded
}

func (a *App) defaultRecoveryMiddleware() HandlerFunc {
	return func(c Ctx) error {
		defer func() {
			if r := recover(); r != nil {
				if dc, ok := c.(*DefaultCtx); ok && !dc.responded {
					a.handleError(c, NewPanicError(r))
				} else {
					if dc, ok := c.(*DefaultCtx); ok {
						abortFailedResponse(dc)
					}
					args := []any{"method", c.Method(), "path", c.Path(), "ip", c.IP(), "panic", "handler panic after response"}
					if a.cfg.Debug || a.cfg.ErrorOptions.LogInternal {
						args = append(args, "detail", RedactSecrets(fmt.Sprint(r)), "stack", RedactSecrets(string(debug.Stack())))
					}
					a.logger.Error("panic recovered", args...)
				}
			}
		}()
		return c.Next()
	}
}

// handleError is the single request-context error boundary. Applications can
// customize the response through ErrorHandler; if that handler panics or leaves
// the request unanswered, the safe built-in renderer still produces a response.
func (a *App) handleError(ctx Ctx, err error) {
	if ctx == nil || err == nil {
		return
	}
	if dc, ok := ctx.(*DefaultCtx); ok && dc.responded {
		return
	}
	func() {
		defer func() {
			if r := recover(); r != nil && a.logger != nil {
				a.logger.Error("error handler panicked", "panic", RedactSecrets(fmt.Sprint(r)))
			}
		}()
		a.cfg.ErrorHandler(ctx, err)
	}()
	if dc, ok := ctx.(*DefaultCtx); !ok || !dc.responded {
		_ = ctx.SafeErrorResponse(err)
	}
}

func abortFailedResponse(ctx *DefaultCtx) {
	if ctx == nil || !ctx.responded {
		return
	}
	if ctx.h2 != nil {
		ctx.h2.abort(h2InternalError)
		return
	}
	ctx.forceClose = true
}

func (a *App) dispatch(ctx *DefaultCtx) {
	// Fast mode is explicitly for trusted, benchmark-oriented deployments. Avoid
	// the per-request clock reads and metrics atomics here; applications that
	// need request accounting should use NewProduction or install the metrics
	// middleware, while the low-level Metrics snapshot remains available for
	// production-mode servers.
	if a.fastHTTP1 {
		a.dispatchCore(ctx)
		return
	}
	started := time.Now()
	defer func() {
		status := ctx.status
		if status == 0 {
			status = StatusOK
		}
		a.metrics.recordRequest(status, uint64(time.Since(started).Nanoseconds()))
	}()
	a.dispatchCore(ctx)
}

// tryAcquireInFlight reserves one slot from the server-wide request budget.
// HTTP/2 calls it before starting a handler goroutine; HTTP/1 acquires through
// the resource-guard middleware after request parsing.
func (a *App) tryAcquireInFlight() bool {
	limit := a.cfg.MaxInFlightRequests
	if limit <= 0 {
		return true
	}
	for {
		current := a.inFlightRequests.Load()
		if current >= limit {
			return false
		}
		if a.inFlightRequests.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func (a *App) releaseInFlight() {
	if a.cfg.MaxInFlightRequests > 0 {
		a.inFlightRequests.Add(-1)
	}
}

func (a *App) dispatchCore(ctx *DefaultCtx) {
	ctx.params = ctx.params[:0]
	path := ctx.path()

	handler := a.router.FindBytes(ctx.Header.Method, path, &ctx.params)
	if handler == nil && bytesEqualFold(ctx.Header.Method, MethodHEADBytes) {
		ctx.params = ctx.params[:0]
		handler = a.router.FindBytes(MethodGETBytes, path, &ctx.params)
	}

	if handler == nil {
		allowed := a.router.Allowed(path)
		if bytesEqualFold(ctx.Header.Method, MethodOPTIONSBytes) && len(path) == 1 && path[0] == '*' {
			allowed = a.router.Methods()
		}
		fallback := func(ctx Ctx) error {
			if len(allowed) == 0 {
				return a.cfg.NotFoundHandler(ctx)
			}
			ctx.Set("Allow", strings.Join(allowed, ", "))
			if bytesEqualFold(ctx.RequestHeader().Method, MethodOPTIONSBytes) {
				return a.cfg.OptionsHandler(ctx, allowed)
			}
			return a.cfg.MethodNotAllowed(ctx, allowed)
		}
		if a.hasMiddleware {
			handler = a.chain([]HandlerFunc{fallback})
		} else {
			handler = fallback
		}
	}

	err := handler(ctx)
	if errors.Is(err, ErrRewrite) {
		if ctx.responded {
			return
		}
		for rewrites := 1; ; rewrites++ {
			if rewrites > 8 {
				a.handleError(ctx, NewHTTPError(StatusLoopDetected, "REWRITE_LOOP", "Too many internal rewrites"))
				return
			}
			ctx.params = ctx.params[:0]
			path = ctx.path()
			handler = a.router.FindBytes(ctx.Header.Method, path, &ctx.params)
			if handler == nil && bytesEqualFold(ctx.Header.Method, MethodHEADBytes) {
				ctx.params = ctx.params[:0]
				handler = a.router.FindBytes(MethodGETBytes, path, &ctx.params)
			}
			if handler == nil {
				allowed := a.router.Allowed(path)
				fallback := func(ctx Ctx) error {
					if len(allowed) == 0 {
						return a.cfg.NotFoundHandler(ctx)
					}
					ctx.Set("Allow", strings.Join(allowed, ", "))
					if bytesEqualFold(ctx.RequestHeader().Method, MethodOPTIONSBytes) {
						return a.cfg.OptionsHandler(ctx, allowed)
					}
					return a.cfg.MethodNotAllowed(ctx, allowed)
				}
				if a.hasMiddleware {
					handler = a.chain([]HandlerFunc{fallback})
				} else {
					handler = fallback
				}
			}
			err = handler(ctx)
			if !errors.Is(err, ErrRewrite) {
				break
			}
			if ctx.responded {
				return
			}
		}
	}

	// A handler may ignore an error returned while consuming a bounded body
	// (for example, by calling Body() and then returning nil). Preserve the
	// limit violation so it cannot silently become a successful response. Once
	// response headers are committed they cannot be replaced, so force the
	// connection closed instead of reusing it after a rejected request body.
	if bodyErr := RequestBodyLimitError(ctx); bodyErr != nil {
		if ctx.responded {
			ctx.forceClose = true
			return
		}
		err = bodyErr
	}

	if err != nil {
		if ctx.responded {
			// The response is already committed, so it cannot be replaced by
			// an error document. Abort the stream, or close the HTTP/1
			// connection, so clients do not treat a partial response as complete.
			abortFailedResponse(ctx)
		} else {
			a.handleError(ctx, err)
		}
	} else if !ctx.responded {
		_ = ctx.SendStatus(200)
	}

}

// chain combines global middleware + route-specific handlers into one HandlerFunc.
// For the common case (no middleware, single handler), returns handler directly — zero alloc.
func (a *App) chain(handlers []HandlerFunc) HandlerFunc {
	if len(a.middleware) == 0 && a.reliability == nil && len(handlers) == 1 {
		return handlers[0]
	}

	extra := 0
	if a.reliability != nil && len(handlers) > 0 {
		extra = 1
	}
	all := make([]HandlerFunc, 0, len(a.middleware)+len(handlers)+extra)
	all = append(all, a.middleware...)
	// Reliability needs the authenticated principal and normalized client IP,
	// but must still run before the endpoint performs business work. Treat the
	// final route handler as the endpoint and place reliability after all global
	// and route-level middleware.
	if a.reliability != nil && len(handlers) > 0 {
		all = append(all, handlers[:len(handlers)-1]...)
		all = append(all, a.reliability.Middleware())
		all = append(all, handlers[len(handlers)-1])
	} else {
		all = append(all, handlers...)
	}

	return func(ctx Ctx) error {
		dc, ok := ctx.(*DefaultCtx)
		if !ok {
			return NewHTTPError(StatusInternalServerError, "INVALID_CTX", "handler context does not support middleware chaining")
		}
		dc.handlers = all
		dc.handlerIndex = 0
		return dc.Next()
	}
}

// ── Helpers ────────────────────────────────────────────────────────────────

func findHeaderEnd(b []byte) int {
	// bytes.Index uses optimized runtime routines on supported architectures and
	// is materially cheaper than a Go byte-by-byte loop for pipelined traffic.
	return bytes.Index(b, strHeaderEnd)
}

func (a *App) emitError(err error) {
	for _, fn := range a.hooks.onError {
		fn(err)
	}
}

func hasUpgradeH2C(ctx *DefaultCtx) bool {
	upgrade := trimOWS(ctx.Header.Upgrade)
	if len(upgrade) == 0 || !strEqFold(upgrade, "h2c") {
		return false
	}
	settings := trimOWS(ctx.Header.HTTP2Settings)
	if len(settings) == 0 {
		return false
	}
	conn := trimOWS(ctx.Header.Peek(HeaderConnectionBytes))
	return hasHeaderToken(conn, "upgrade") && hasHeaderToken(conn, "http2-settings")
}

func readH2CUpgradeBody(conn net.Conn, ctx *DefaultCtx, buffered []byte, bodyStart, maxBody int, timeout time.Duration, reserve func(int) bool) ([]byte, error) {
	data := buffered[bodyStart:]
	if ctx.Header.Chunked {
		body, leftover, trailers, err := readChunkedBodyWithLimits(conn, data, maxBody, ctx.server.cfg.MaxHeaderListSize, timeout, reserve)
		if err != nil {
			return nil, err
		}
		ctx.body, ctx.trailers = body, trailers
		return leftover, nil
	}
	length := ctx.Header.ContentLength
	if length > maxBody {
		return nil, ErrBodyTooLarge
	}
	if length == 0 {
		return data, nil
	}
	if len(data) < length {
		body := make([]byte, length)
		copy(body, data)
		if timeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		}
		if _, err := io.ReadFull(conn, body[len(data):]); err != nil {
			return nil, err
		}
		ctx.body = body
		return nil, nil
	}
	ctx.body = data[:length]
	return data[length:], nil
}

func isExpectedConnErr(err error) bool {
	return errors.Is(err, net.ErrClosed)
}

func isTimeoutErr(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func defaultErrorHandler(ctx Ctx, err error) {
	_ = ctx.SafeErrorResponse(err)
}

func defaultNotFoundHandler(ctx Ctx) error {
	// Skip logging for static file requests (js, css, json, png, jpg, etc.)
	if isStaticFile(ctx.Path()) {
		return ctx.SendStatus(404)
	}
	return NotFound("Resource not found")
}

func isStaticFile(path string) bool {
	n := len(path)
	if n < 3 {
		return false
	}

	// Find extension start from the end.
	// Stop at slash so `/api/users.v1/list` does not scan too far.
	dot := -1
	for i := n - 1; i >= 0; i-- {
		switch path[i] {
		case '.':
			dot = i
			i = -1
		case '/', '\\':
			i = -1
		}
	}

	if dot < 0 || dot == n-1 {
		return false
	}

	ext := path[dot:]

	switch len(ext) {
	case 3:
		return eqExt(ext, ".js") ||
			eqExt(ext, ".gz")

	case 4:
		switch lower(ext[1]) {
		case 'c':
			return eqExt(ext, ".css") || eqExt(ext, ".csv")
		case 'g':
			return eqExt(ext, ".gif")
		case 'i':
			return eqExt(ext, ".ico")
		case 'j':
			return eqExt(ext, ".jpg")
		case 'm':
			return eqExt(ext, ".mp3") || eqExt(ext, ".mp4")
		case 'o':
			return eqExt(ext, ".ogg") || eqExt(ext, ".otf")
		case 'p':
			return eqExt(ext, ".png") || eqExt(ext, ".pdf")
		case 's':
			return eqExt(ext, ".svg")
		case 't':
			return eqExt(ext, ".ttf") || eqExt(ext, ".txt") || eqExt(ext, ".tar")
		case 'w':
			return eqExt(ext, ".wav")
		case 'x':
			return eqExt(ext, ".xml")
		case 'z':
			return eqExt(ext, ".zip")
		}

	case 5:
		switch lower(ext[1]) {
		case 'h':
			return eqExt(ext, ".html")
		case 'j':
			return eqExt(ext, ".json") || eqExt(ext, ".jpeg")
		case 'w':
			return eqExt(ext, ".webm") || eqExt(ext, ".webp") || eqExt(ext, ".woff")
		}

	case 6:
		return eqExt(ext, ".woff2")
	}

	return false
}

func eqExt(s, ext string) bool {
	if len(s) != len(ext) {
		return false
	}
	for i := 0; i < len(ext); i++ {
		if lower(s[i]) != ext[i] {
			return false
		}
	}
	return true
}

func lower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

func defaultMethodNotAllowedHandler(ctx Ctx, allowed []string) error {
	ctx.Set("Allow", strings.Join(allowed, ", "))
	return MethodNotAllowed("Method not allowed")
}

func defaultOptionsHandler(ctx Ctx, allowed []string) error {
	ctx.Set("Allow", strings.Join(allowed, ", "))
	return ctx.SendStatus(StatusNoContent)
}

func (a *App) recordError(code string) {
	if code == "" {
		code = "UNKNOWN"
	}
	if code == ErrorCountOverflowCode || len(code) > maxErrorCodeBytes {
		a.errorOverflow.Add(1)
		return
	}
	if value, ok := a.errorCounts.Load(code); ok {
		value.(*atomic.Uint64).Add(1)
		return
	}
	a.errorCountsMu.Lock()
	if value, ok := a.errorCounts.Load(code); ok {
		a.errorCountsMu.Unlock()
		value.(*atomic.Uint64).Add(1)
		return
	}
	if a.errorCountSize >= maxTrackedErrorCodes {
		a.errorCountsMu.Unlock()
		a.errorOverflow.Add(1)
		return
	}
	counter := &atomic.Uint64{}
	a.errorCounts.Store(code, counter)
	a.errorCountSize++
	a.errorCountsMu.Unlock()
	counter.Add(1)
}

// ErrorCount returns the number of errors rendered for a stable error code.
// Codes longer than 128 bytes and codes beyond the 256-code per-app limit are
// aggregated under ErrorCountOverflowCode.
func (a *App) ErrorCount(code string) uint64 {
	if code == ErrorCountOverflowCode {
		return a.errorOverflow.Load()
	}
	value, ok := a.errorCounts.Load(code)
	if !ok {
		return 0
	}
	return value.(*atomic.Uint64).Load()
}

// Reliability returns the configured reliability runtime, if enabled.
func (a *App) Reliability() *Reliability { return a.reliability }

// Queue returns the embedded durable queue when reliability queue support is enabled.
func (a *App) Queue() *DurableQueue {
	if a.reliability == nil {
		return nil
	}
	return a.reliability.Queue()
}

// Pre-allocated 400 error response
var plainTextCT = []byte("text/plain; charset=utf-8")
