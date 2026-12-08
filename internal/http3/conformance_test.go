package http3

import (
	"net"
	"net/http"
	"testing"
	"time"
)

func TestHTTP3RequestHeadValidation(t *testing.T) {
	valid := []Field{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.com"},
		{Name: ":path", Value: "/index.html"},
		{Name: "accept", Value: "*/*"},
	}
	head, err := DecodeRequestHead(valid, false)
	if err != nil {
		t.Fatalf("valid request head failed: %v", err)
	}
	if head.Method != http.MethodGet || head.Path != "/index.html" {
		t.Fatalf("unexpected decoded head: %+v", head)
	}

	cases := []struct {
		name   string
		fields []Field
		ext    bool
	}{
		{
			name: "pseudo-after-regular",
			fields: []Field{
				{Name: "accept", Value: "*/*"},
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
			},
		},
		{
			name: "duplicate-method",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":method", Value: "POST"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
			},
		},
		{
			name: "uppercase-header",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "User-Agent", Value: "test"},
			},
		},
		{
			name: "forbidden-connection-header",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "connection", Value: "keep-alive"},
			},
		},
		{
			name: "forbidden-te-non-trailers",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "te", Value: "gzip"},
			},
		},
		{
			name: "extended-connect-disabled",
			fields: []Field{
				{Name: ":method", Value: "CONNECT"},
				{Name: ":protocol", Value: "websocket"},
				{Name: ":scheme", Value: "https"},
				{Name: ":authority", Value: "example.com"},
				{Name: ":path", Value: "/ws"},
			},
			ext: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeRequestHead(tc.fields, tc.ext); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestQPACKRejectsDynamicTableWhenDisabled(t *testing.T) {
	// Indexed Field Line with dynamic table reference (not static: bit 6 = 0, i.e. 0x80).
	if _, err := DecodeFieldSection([]byte{0x00, 0x00, 0x80}, 4096, 64); err == nil {
		t.Fatal("expected dynamic QPACK reference to be rejected when capacity is 0")
	}
	// Non-zero Required Insert Count prefix.
	if _, err := DecodeFieldSection([]byte{0x01, 0x00, 0xc0}, 4096, 64); err == nil {
		t.Fatal("expected non-zero Required Insert Count to be rejected")
	}
}

func BenchmarkQPACKRoundTrip(b *testing.B) {
	fields := []Field{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
		{Name: "x-served-protocol", Value: "HTTP/3.0"},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		enc, err := EncodeFieldSection(fields, 16<<10)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := DecodeFieldSection(enc, 16<<10, 64); err != nil {
			b.Fatal(err)
		}
	}
}

type mockECNPacketConn struct {
	lastWriteECN uint8
	readECN      uint8
}

func (m *mockECNPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	return copy(p, "hi"), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}, nil
}
func (m *mockECNPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (m *mockECNPacketConn) Close() error                              { return nil }
func (m *mockECNPacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}
}
func (m *mockECNPacketConn) SetDeadline(time.Time) error      { return nil }
func (m *mockECNPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (m *mockECNPacketConn) SetWriteDeadline(time.Time) error { return nil }
func (m *mockECNPacketConn) ReadFromECN(p []byte) (int, net.Addr, uint8, error) {
	n, addr, err := m.ReadFrom(p)
	return n, addr, m.readECN, err
}
func (m *mockECNPacketConn) WriteToECN(p []byte, _ net.Addr, ecn uint8) (int, uint8, error) {
	m.lastWriteECN = ecn
	return len(p), ecn, nil
}

func TestECNSocketCustomPacketConn(t *testing.T) {
	mock := &mockECNPacketConn{readECN: 0x03}
	sock := newECNSocket(mock)
	n, writtenECN, err := sock.WriteToECN([]byte("ping"), mock.LocalAddr(), 0x02)
	if err != nil || n != 4 || writtenECN != 0x02 || mock.lastWriteECN != 0x02 {
		t.Fatalf("unexpected WriteToECN result: n=%d written=%d last=%d err=%v", n, writtenECN, mock.lastWriteECN, err)
	}
	buf := make([]byte, 16)
	rn, _, gotECN, err := sock.ReadFrom(buf)
	if err != nil || rn != 2 || gotECN != 0x03 {
		t.Fatalf("unexpected ReadFrom result: n=%d ecn=%d err=%v", rn, gotECN, err)
	}
}
