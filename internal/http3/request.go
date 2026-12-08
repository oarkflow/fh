package http3

import (
	"errors"
	"strings"
)

var ErrMalformedRequest = errors.New("http3: malformed request")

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

func DecodeRequestHead(fields []Field, enableExtendedConnect bool) (RequestHead, error) {
	var head RequestHead
	seenPseudo := make(map[string]struct{}, 5)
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
			if _, ok := seenPseudo[field.Name]; ok {
				return RequestHead{}, ErrMalformedRequest
			}
			seenPseudo[field.Name] = struct{}{}
			switch field.Name {
			case ":method":
				head.Method = field.Value
			case ":scheme":
				head.Scheme = field.Value
			case ":authority":
				head.Authority = field.Value
			case ":path":
				head.Path = field.Value
			case ":protocol":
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
	if hostSeen && host == "" {
		return RequestHead{}, ErrMalformedRequest
	}
	if hostSeen {
		if head.Authority != "" && !strings.EqualFold(host, head.Authority) {
			return RequestHead{}, ErrMalformedRequest
		}
		if head.Authority == "" {
			head.Authority = host
		}
	}
	if head.Protocol != "" && !validHTTPToken(head.Protocol) {
		return RequestHead{}, ErrMalformedRequest
	}
	if head.Method == "CONNECT" {
		if head.Protocol == "" {
			if head.Authority == "" || head.Scheme != "" || head.Path != "" {
				return RequestHead{}, ErrMalformedRequest
			}
		} else if !enableExtendedConnect || head.Authority == "" || head.Scheme == "" || head.Path == "" {
			return RequestHead{}, ErrMalformedRequest
		}
	} else {
		if head.Protocol != "" || head.Scheme == "" || head.Path == "" {
			return RequestHead{}, ErrMalformedRequest
		}
	}
	if head.Scheme != "" && head.Scheme != "http" && head.Scheme != "https" {
		return RequestHead{}, ErrMalformedRequest
	}
	if (head.Scheme == "http" || head.Scheme == "https") && head.Authority == "" {
		return RequestHead{}, ErrMalformedRequest
	}
	if head.Method != "CONNECT" || head.Protocol != "" {
		if head.Scheme == "" {
			return RequestHead{}, ErrMalformedRequest
		}
	}
	return head, nil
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
