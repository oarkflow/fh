package http3

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

var ErrMalformedRequest = errors.New("http3: malformed request")
var ErrExtendedConnectNotEnabled = errors.New("http3: peer did not enable extended CONNECT")

type RequestHead struct {
	Method           string
	Scheme           string
	Authority        string
	Path             string
	Protocol         string
	Headers          []Field
	ContentLength    int64
	HasContentLength bool
}

type extendedConnectProtocolKey struct{}

// ExtendedConnectProtocol returns the protocol token from an Extended CONNECT
// request. It returns false for ordinary requests and classic CONNECT.
func ExtendedConnectProtocol(request *http.Request) (string, bool) {
	if request == nil {
		return "", false
	}
	protocol, ok := request.Context().Value(extendedConnectProtocolKey{}).(string)
	return protocol, ok
}

func withExtendedConnectProtocol(ctx context.Context, protocol string) context.Context {
	if protocol == "" {
		return ctx
	}
	return context.WithValue(ctx, extendedConnectProtocolKey{}, protocol)
}

func DecodeRequestHead(fields []Field, enableExtendedConnect bool) (RequestHead, error) {
	var head RequestHead
	var seenPseudo uint8
	regularSeen := false
	var host string
	hostSeen := false
	head.ContentLength = -1
	for _, field := range fields {
		if !validQPACKName(field.Name) || !validFieldValue(field.Value) {
			return RequestHead{}, ErrMalformedRequest
		}
		if strings.HasPrefix(field.Name, ":") {
			if regularSeen {
				return RequestHead{}, ErrMalformedRequest
			}
			switch field.Name {
			case ":method":
				if seenPseudo&1 != 0 {
					return RequestHead{}, ErrMalformedRequest
				}
				seenPseudo |= 1
				head.Method = field.Value
			case ":scheme":
				if seenPseudo&2 != 0 {
					return RequestHead{}, ErrMalformedRequest
				}
				seenPseudo |= 2
				head.Scheme = field.Value
			case ":authority":
				if seenPseudo&4 != 0 {
					return RequestHead{}, ErrMalformedRequest
				}
				seenPseudo |= 4
				head.Authority = field.Value
			case ":path":
				if seenPseudo&8 != 0 {
					return RequestHead{}, ErrMalformedRequest
				}
				seenPseudo |= 8
				head.Path = field.Value
			case ":protocol":
				if seenPseudo&16 != 0 {
					return RequestHead{}, ErrMalformedRequest
				}
				seenPseudo |= 16
				head.Protocol = field.Value
			default:
				return RequestHead{}, ErrMalformedRequest
			}
			continue
		}
		regularSeen = true
		switch field.Name {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade":
			return RequestHead{}, ErrMalformedRequest
		case "te":
			if !strings.EqualFold(strings.TrimSpace(field.Value), "trailers") {
				return RequestHead{}, ErrMalformedRequest
			}
		case "host":
			if hostSeen {
				return RequestHead{}, ErrMalformedRequest
			}
			hostSeen = true
			host = field.Value
		case "content-length":
			length, err := parseContentLength(field.Value)
			if err != nil || head.HasContentLength && head.ContentLength != length {
				return RequestHead{}, ErrMalformedRequest
			}
			head.ContentLength, head.HasContentLength = length, true
		}
		head.Headers = append(head.Headers, field)
	}
	if !validHTTPToken(head.Method) {
		return RequestHead{}, ErrMalformedRequest
	}
	if head.Method == "CONNECT" && seenPseudo&4 == 0 {
		// Both classic and extended CONNECT identify their target using the
		// :authority pseudo-header; Host cannot substitute for it.
		return RequestHead{}, ErrMalformedRequest
	}
	if seenPseudo&4 != 0 && head.Authority == "" {
		return RequestHead{}, ErrMalformedRequest
	}
	if hostSeen && host == "" {
		return RequestHead{}, ErrMalformedRequest
	}
	if hostSeen {
		if !validRequestAuthority(host, false, false) {
			return RequestHead{}, ErrMalformedRequest
		}
		if head.Authority != "" && host != head.Authority {
			return RequestHead{}, ErrMalformedRequest
		}
		if head.Authority == "" {
			head.Authority = host
		}
	}
	protocolPresent := seenPseudo&16 != 0
	allowAuthorityUserInfo := head.Scheme != "" && !strings.EqualFold(head.Scheme, "http") &&
		!strings.EqualFold(head.Scheme, "https") && !(head.Method == "CONNECT" && !protocolPresent)
	if head.Authority != "" && !validRequestAuthority(head.Authority, head.Method == "CONNECT" && !protocolPresent, allowAuthorityUserInfo) {
		return RequestHead{}, ErrMalformedRequest
	}
	if protocolPresent && !validHTTPToken(head.Protocol) {
		return RequestHead{}, ErrMalformedRequest
	}
	if head.Method == "CONNECT" {
		if !protocolPresent {
			if head.Authority == "" || head.Scheme != "" || head.Path != "" {
				return RequestHead{}, ErrMalformedRequest
			}
		} else if !enableExtendedConnect || head.Authority == "" || head.Scheme == "" || head.Path == "" {
			return RequestHead{}, ErrMalformedRequest
		}
	} else {
		if protocolPresent || head.Scheme == "" || head.Path == "" {
			return RequestHead{}, ErrMalformedRequest
		}
	}
	if head.Scheme != "" {
		if !validURIScheme(head.Scheme) {
			return RequestHead{}, ErrMalformedRequest
		}
		head.Scheme = strings.ToLower(head.Scheme)
	}
	if (head.Scheme == "http" || head.Scheme == "https") && head.Authority == "" {
		return RequestHead{}, ErrMalformedRequest
	}
	if head.Method != "CONNECT" || head.Protocol != "" {
		if head.Scheme == "" {
			return RequestHead{}, ErrMalformedRequest
		}
		if !validRequestPath(head.Method, head.Path) {
			return RequestHead{}, ErrMalformedRequest
		}
	}
	return head, nil
}

func validURIScheme(scheme string) bool {
	if len(scheme) == 0 || !isASCIIAlpha(scheme[0]) {
		return false
	}
	for i := 1; i < len(scheme); i++ {
		c := scheme[i]
		if !isASCIIAlpha(c) && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func isASCIIAlpha(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func validRequestPath(method, path string) bool {
	if path == "*" {
		return method == "OPTIONS"
	}
	if len(path) == 0 || path[0] != '/' {
		return false
	}
	query := false
	for i := 0; i < len(path); i++ {
		c := path[i]
		if c == '?' && !query {
			query = true
			continue
		}
		if c == '%' {
			if i+2 >= len(path) || !isHex(path[i+1]) || !isHex(path[i+2]) {
				return false
			}
			i += 2
			continue
		}
		if isURIUnreserved(c) || isURISubDelimiter(c) || c == ':' || c == '@' || c == '/' || query && c == '?' {
			continue
		}
		return false
	}
	return true
}

func isURIUnreserved(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '-' || c == '.' || c == '_' || c == '~'
}

func isURISubDelimiter(c byte) bool {
	switch c {
	case '!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=':
		return true
	default:
		return false
	}
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func validRequestAuthority(authority string, requirePort, allowUserInfo bool) bool {
	if authority == "" || strings.ContainsAny(authority, "/?#\\") {
		return false
	}
	u, err := url.Parse("//" + authority)
	if err != nil || u.Hostname() == "" || u.User != nil && !allowUserInfo ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	if u.User == nil && u.Host != authority || u.User != nil && u.User.String()+"@"+u.Host != authority {
		return false
	}
	return !requirePort || u.Port() != ""
}

func validHTTPToken(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '!' || c == '#' || c == '$' || c == '%' || c == '&' || c == '\'' ||
			c == '*' || c == '+' || c == '-' || c == '.' || c == '^' || c == '_' ||
			c == '`' || c == '|' || c == '~') {
			return false
		}
	}
	return true
}

func validFieldValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == 0 || c == '\r' || c == '\n' || c == 0x7f || c < 0x20 && c != '\t' {
			return false
		}
	}
	return true
}

func parseContentLength(value string) (int64, error) {
	if value == "" {
		return 0, ErrMalformedRequest
	}
	var n int64
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c < '0' || c > '9' {
			return 0, ErrMalformedRequest
		}
		digit := int64(c - '0')
		if n > (1<<63-1-digit)/10 {
			return 0, ErrMalformedRequest
		}
		n = n*10 + digit
	}
	return n, nil
}
