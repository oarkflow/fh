package fh

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	fhx "github.com/oarkflow/fh/pkg/exchange"
)

func TestFHXHTTPUploadDownloadJSONAndBinary(t *testing.T) {
	for _, codec := range []fhx.Codec{fhx.CodecJSON, fhx.CodecBinary} {
		t.Run(codec.MediaType(), func(t *testing.T) {
			app := New()
			var handlerCalls atomic.Int32
			app.Exchange("/exchange", ExchangeConfig{Owner: func(Ctx) string { return "test-user" }}, func(ctx context.Context, op string, upload io.Reader, download io.Writer) error {
				handlerCalls.Add(1)
				body, err := io.ReadAll(upload)
				if err != nil {
					return err
				}
				_, err = download.Write(append([]byte(op+":"), body...))
				return err
			})
			sessionID, token := "test_exchange_123", "opaque-resume-token"
			frames, err := fhx.MarshalFrames(codec,
				fhx.Frame{Version: fhx.Version, Type: fhx.FrameOpen, ExchangeID: sessionID, Operation: "echo", RequestHash: fhx.Fingerprint([]byte("hello world")), ResumeToken: token},
				fhx.Frame{Version: fhx.Version, Type: fhx.FrameData, ExchangeID: sessionID, Sequence: 1, Payload: []byte("hello world")},
				fhx.Frame{Version: fhx.Version, Type: fhx.FrameEnd, ExchangeID: sessionID},
			)
			if err != nil {
				t.Fatal(err)
			}
			contentType := fhx.MediaTypeJSON
			if codec == fhx.CodecBinary {
				contentType = fhx.MediaTypeBinary
			}
			conn := runPipeApp(t, app)
			partial, err := fhx.MarshalFrames(codec,
				fhx.Frame{Version: fhx.Version, Type: fhx.FrameOpen, ExchangeID: sessionID, Operation: "echo", RequestHash: fhx.Fingerprint([]byte("hello world")), ResumeToken: token},
				fhx.Frame{Version: fhx.Version, Type: fhx.FrameData, ExchangeID: sessionID, Sequence: 1, Payload: []byte("hello world")},
			)
			if err != nil {
				t.Fatal(err)
			}
			partialRequest := fmt.Sprintf("POST /exchange HTTP/1.1\r\nHost: local\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n%s", contentType, len(partial), partial)
			if _, err = io.WriteString(conn, partialRequest); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(conn)
			response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != http.StatusBadRequest {
				t.Fatalf("partial upload status=%v", response.Status)
			}
			request := fmt.Sprintf("POST /exchange HTTP/1.1\r\nHost: local\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n%s", contentType, len(frames), frames)
			if _, err = io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			response, err = http.ReadResponse(reader, &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatal(err)
			}
			acceptBody, err := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if err != nil || response.StatusCode != http.StatusOK {
				t.Fatalf("upload status=%v err=%v body=%s", response.Status, err, acceptBody)
			}
			accepted, err := fhx.DecodeFrame(bytes.NewReader(acceptBody), codec, fhx.DefaultMaxFrameBytes)
			if err != nil || accepted.Type != fhx.FrameAccept || accepted.Checkpoint != 1 {
				t.Fatalf("accepted frame=%+v err=%v", accepted, err)
			}
			if _, err = io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			response, err = http.ReadResponse(reader, &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK || handlerCalls.Load() != 1 {
				t.Fatalf("replay status=%v handler calls=%d", response.Status, handlerCalls.Load())
			}
			accept := fhx.MediaTypeJSON
			if codec == fhx.CodecBinary {
				accept = fhx.MediaTypeBinary
			}
			request = fmt.Sprintf("GET /exchange HTTP/1.1\r\nHost: local\r\nAccept: %s\r\n%s: %s\r\n%s: %s\r\n%s: 0\r\n\r\n", accept, fhx.HeaderExchangeID, sessionID, fhx.HeaderResumeToken, token, fhx.HeaderAfter)
			if _, err = io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			response, err = http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if err != nil || response.StatusCode != http.StatusOK {
				t.Fatalf("download status=%v err=%v body=%s", response.Status, err, body)
			}
			frameReader := bufio.NewReader(bytes.NewReader(body))
			frame, err := fhx.DecodeFrame(frameReader, codec, fhx.DefaultMaxFrameBytes)
			if err != nil || frame.Type != fhx.FrameData || string(frame.Payload) != "echo:hello world" {
				t.Fatalf("data frame=%+v err=%v", frame, err)
			}
			end, err := fhx.DecodeFrame(frameReader, codec, fhx.DefaultMaxFrameBytes)
			if err != nil || end.Type != fhx.FrameEnd || end.Checkpoint != 1 {
				t.Fatalf("end frame=%+v err=%v", end, err)
			}
			request = fmt.Sprintf("GET /exchange HTTP/1.1\r\nHost: local\r\n%s: %s\r\n%s: wrong-token\r\n\r\n", fhx.HeaderExchangeID, sessionID, fhx.HeaderResumeToken)
			if _, err = io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			response, err = http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != http.StatusForbidden {
				t.Fatalf("wrong token status=%v", response.Status)
			}
		})
	}
}

func TestFHXAcceptNegotiationHonorsQuality(t *testing.T) {
	if got := exchangeAcceptCodec("application/fhx;q=0"); got != fhx.CodecJSON {
		t.Fatalf("q=0 binary selected: %v", got)
	}
	if got := exchangeAcceptCodec("application/fhx;q=0.2, application/fhx+json;q=0.8"); got != fhx.CodecJSON {
		t.Fatalf("lower quality binary selected: %v", got)
	}
	if got := exchangeAcceptCodec("application/fhx;q=0.9, application/fhx+json;q=0.2"); got != fhx.CodecBinary {
		t.Fatalf("higher quality binary not selected: %v", got)
	}
}
