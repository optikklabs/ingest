package otlphttp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/optikklabs/ingest/internal/infra/auth"
)

const maxBodyBytes = 16 << 20

var errUnsupportedEncoding = errors.New("unsupported content encoding")

func Export[Req proto.Message, Resp proto.Message](resolver auth.TenantResolver, newReq func() Req, export func(context.Context, Req) (Resp, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenant, err := auth.ResolveGRPC(r.Context(), resolver, r.Header.Get(auth.APIKeyHeader))
		if err != nil {
			writeError(w, err)
			return
		}
		contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || (contentType != "application/x-protobuf" && contentType != "application/json") {
			http.Error(w, "unsupported OTLP content type", http.StatusUnsupportedMediaType)
			return
		}
		body, err := readBody(w, r)
		if err != nil {
			var maxErr *http.MaxBytesError
			switch {
			case errors.As(err, &maxErr):
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			case errors.Is(err, errUnsupportedEncoding):
				http.Error(w, "unsupported content encoding", http.StatusUnsupportedMediaType)
			default:
				http.Error(w, "invalid request body", http.StatusBadRequest)
			}
			return
		}
		req := newReq()
		if contentType == "application/json" {
			err = decodeOTLPJSON(body, req)
		} else {
			err = proto.Unmarshal(body, req)
		}
		if err != nil {
			http.Error(w, "invalid OTLP request", http.StatusBadRequest)
			return
		}
		resp, err := export(auth.WithTenantID(r.Context(), tenant), req)
		if err != nil {
			writeError(w, err)
			return
		}
		if contentType == "application/x-protobuf" {
			b, err := proto.Marshal(resp)
			if err != nil {
				http.Error(w, "failed to encode OTLP response", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(b)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(protojson.Format(resp)))
	}
}

// readBody reads the request body, inflating gzip payloads (the OTel
// Collector default). The size cap applies to decompressed bytes, so a gzip
// bomb cannot expand past maxBodyBytes.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))) {
	case "", "identity":
		return io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	case "gzip":
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, zr, maxBodyBytes))
		return body, errors.Join(err, zr.Close())
	default:
		return nil, errUnsupportedEncoding
	}
}

func writeError(w http.ResponseWriter, err error) {
	var httpCode int
	switch status.Code(err) {
	case codes.Unauthenticated:
		httpCode = http.StatusUnauthorized
	case codes.InvalidArgument:
		httpCode = http.StatusBadRequest
	case codes.ResourceExhausted:
		w.Header().Set("Retry-After", "1")
		httpCode = http.StatusTooManyRequests
	case codes.Unavailable:
		httpCode = http.StatusServiceUnavailable
	default:
		httpCode = http.StatusInternalServerError
	}
	http.Error(w, status.Convert(err).Message(), httpCode)
}

// OTLP JSON uses hexadecimal IDs. Other bytes follow protobuf JSON mapping.
func decodeOTLPJSON(body []byte, req proto.Message) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	if doc == nil || dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid OTLP JSON")
	}
	if err := convertIDs(doc, req.ProtoReflect().Descriptor()); err != nil {
		return err
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, req)
}

func convertIDs(obj map[string]any, desc protoreflect.MessageDescriptor) error {
	for name, value := range obj {
		field := desc.Fields().ByJSONName(name)
		if field == nil {
			field = desc.Fields().ByName(protoreflect.Name(name))
		}
		if field == nil || value == nil {
			continue
		}
		if field.Kind() == protoreflect.BytesKind {
			switch field.Name() {
			case "trace_id", "span_id", "parent_span_id":
				s, ok := value.(string)
				if !ok {
					return errors.New("invalid OTLP identifier")
				}
				id, err := hex.DecodeString(s)
				if err != nil {
					return err
				}
				obj[name] = id
			}
		} else if field.Kind() == protoreflect.MessageKind {
			items := []any{value}
			if field.IsList() {
				items, _ = value.([]any)
			}
			for _, item := range items {
				child, _ := item.(map[string]any)
				if err := convertIDs(child, field.Message()); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
