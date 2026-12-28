package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
)

const (
	defaultMaxJSONBodyBytes      = 32 << 20  // 32 MiB
	defaultMaxMultipartBodyBytes = 256 << 20 // 256 MiB
)

// ErrBodyTooLarge indicates a request body exceeded its configured limit.
var ErrBodyTooLarge = errors.New("request body too large")

// PeekJSONModel reads a JSON request body with the default 32 MiB cap, extracts
// "model" and a lenient "stream" flag, and rewinds r.Body before returning.
func PeekJSONModel(r *http.Request) (string, bool, error) {
	return PeekJSONModelWithLimit(r, defaultMaxJSONBodyBytes)
}

// PeekJSONModelWithLimit reads a JSON request body up to maxBytes, extracts
// "model" and a lenient "stream" flag, and rewinds r.Body before returning.
func PeekJSONModelWithLimit(r *http.Request, maxBytes int64) (string, bool, error) {
	if maxBytes <= 0 {
		maxBytes = defaultMaxJSONBodyBytes
	}
	if r.Body == nil {
		return "", false, errors.New("request body is empty")
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	_ = r.Body.Close()
	if err != nil {
		return "", false, fmt.Errorf("read request body: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return "", false, ErrBodyTooLarge
	}
	model, stream, err := parseJSONModelAndStream(data)
	if err != nil {
		return "", false, err
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	return model, stream, nil
}

// ParseJSONModel extracts the top-level "model" string from a JSON object.
func ParseJSONModel(data []byte) (string, error) {
	model, _, err := parseJSONModelAndStream(data)
	return model, err
}

func parseJSONModelAndStream(data []byte) (string, bool, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return "", false, errors.New("empty JSON body")
	}
	var payload struct {
		Model  string          `json:"model"`
		Stream json.RawMessage `json:"stream"`
	}
	if err := decodeJSON(trimmed, &payload); err != nil {
		return "", false, fmt.Errorf("invalid JSON body: %w", err)
	}
	// Lenient stream parse: only the literal JSON boolean true counts;
	// non-boolean values (including "true") mean false and never 400.
	stream := strings.TrimSpace(string(payload.Stream)) == "true"
	return strings.TrimSpace(payload.Model), stream, nil
}

// RewriteJSONModel replaces the top-level "model" field in the request body
// and rewinds r.Body/ContentLength/GetBody.
func RewriteJSONModel(r *http.Request, newModel string) error {
	return RewriteJSONRequest(r, newModel, nil)
}

// RewriteJSONRequest optionally replaces the top-level "model" field (when
// newModel != "") and injects any missing top-level default parameters from
// defaultParams without overwriting caller-supplied fields, then rewinds
// r.Body/ContentLength/GetBody.
func RewriteJSONRequest(r *http.Request, newModel string, defaultParams map[string]any) error {
	if r.Body == nil {
		return errors.New("request body is empty")
	}
	data, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	if payload == nil {
		return errors.New("JSON body must be an object")
	}
	changed := false
	if newModel != "" {
		encodedModel, err := json.Marshal(newModel)
		if err != nil {
			return err
		}
		payload["model"] = encodedModel
		changed = true
	}
	for k, v := range defaultParams {
		if k == "" || k == "model" {
			continue
		}
		if _, exists := payload[k]; exists {
			continue
		}
		encoded, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("marshal default_params[%q]: %w", k, err)
		}
		payload[k] = encoded
		changed = true
	}
	rewritten := data
	if changed {
		rewritten, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(rewritten))
	r.ContentLength = int64(len(rewritten))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(rewritten)), nil
	}
	return nil
}

// PeekMultipartModel spools a multipart request body to a temporary file with
// the default 256 MiB cap, extracts "model", and rewinds r.Body.
func PeekMultipartModel(r *http.Request) (model string, cleanup func(), err error) {
	return PeekMultipartModelWithLimit(r, defaultMaxMultipartBodyBytes)
}

// PeekMultipartModelWithLimit spools a multipart request body up to maxBytes to
// a temporary file, scans only for the "model" field, and rewinds r.Body.
// Audio bytes never accumulate in memory.
func PeekMultipartModelWithLimit(r *http.Request, maxBytes int64) (model string, cleanup func(), err error) {
	cleanup = func() {}
	if maxBytes <= 0 {
		maxBytes = defaultMaxMultipartBodyBytes
	}
	if r.Body == nil {
		return "", cleanup, errors.New("request body is empty")
	}
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
		return "", cleanup, errors.New("expected multipart/form-data body")
	}
	boundary := params["boundary"]
	if boundary == "" {
		return "", cleanup, errors.New("multipart boundary is missing")
	}

	tmp, err := os.CreateTemp("", "vramsched-multipart-*")
	if err != nil {
		return "", cleanup, fmt.Errorf("create multipart spool file: %w", err)
	}
	tmpName := tmp.Name()
	remove := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	cleanup = remove

	n, err := io.Copy(tmp, io.LimitReader(r.Body, maxBytes+1))
	_ = r.Body.Close()
	if err != nil {
		remove()
		return "", func() {}, fmt.Errorf("spool multipart body: %w", err)
	}
	if n > maxBytes {
		remove()
		return "", func() {}, ErrBodyTooLarge
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		remove()
		return "", func() {}, fmt.Errorf("seek multipart spool: %w", err)
	}

	reader := multipart.NewReader(tmp, boundary)
	found := false
	for {
		part, perr := reader.NextPart()
		if errors.Is(perr, io.EOF) {
			break
		}
		if perr != nil {
			remove()
			return "", func() {}, fmt.Errorf("parse multipart body: %w", perr)
		}
		if part.FormName() == "model" {
			raw, rerr := io.ReadAll(io.LimitReader(part, 4096))
			_ = part.Close()
			if rerr != nil {
				remove()
				return "", func() {}, fmt.Errorf("read multipart model field: %w", rerr)
			}
			model = strings.TrimSpace(string(raw))
			found = true
			break // no need to scan the rest of the audio from disk
		}
		if _, derr := io.Copy(io.Discard, part); derr != nil {
			_ = part.Close()
			remove()
			return "", func() {}, fmt.Errorf("scan multipart body: %w", derr)
		}
		_ = part.Close()
	}
	if !found || model == "" {
		remove()
		return "", func() {}, errors.New("multipart field \"model\" is required")
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		remove()
		return "", func() {}, fmt.Errorf("rewind multipart spool: %w", err)
	}

	r.Body = &tempFileBody{File: tmp, path: tmpName}
	r.ContentLength = n
	r.GetBody = nil
	return model, cleanup, nil
}

// RewriteMultipartModel streams the spooled multipart body to a new temp file
// replacing only the "model" part value, preserving all other parts without
// buffering them in memory. It returns a cleanup function for the new file.
func RewriteMultipartModel(r *http.Request, newModel string) (func(), error) {
	cleanup := func() {}
	if r.Body == nil {
		return cleanup, errors.New("request body is empty")
	}
	mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
		return cleanup, errors.New("expected multipart/form-data body")
	}
	boundary := params["boundary"]
	if boundary == "" {
		return cleanup, errors.New("multipart boundary is missing")
	}
	tmp, err := os.CreateTemp("", "vramsched-multipart-rewrite-*")
	if err != nil {
		return cleanup, fmt.Errorf("create multipart rewrite spool file: %w", err)
	}
	tmpName := tmp.Name()
	remove := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	cleanup = remove

	mr := multipart.NewReader(r.Body, boundary)
	mw := multipart.NewWriter(tmp)
	for {
		part, perr := mr.NextPart()
		if errors.Is(perr, io.EOF) {
			break
		}
		if perr != nil {
			remove()
			return func() {}, fmt.Errorf("parse multipart body: %w", perr)
		}
		var pw io.Writer
		var cerr error
		if part.FileName() != "" {
			pw, cerr = mw.CreateFormFile(part.FormName(), part.FileName())
		} else {
			pw, cerr = mw.CreateFormField(part.FormName())
		}
		if cerr != nil {
			_ = part.Close()
			remove()
			return func() {}, fmt.Errorf("rewrite multipart part: %w", cerr)
		}
		if part.FormName() == "model" {
			_, cerr = io.WriteString(pw, newModel)
		} else {
			_, cerr = io.Copy(pw, part)
		}
		_ = part.Close()
		if cerr != nil {
			remove()
			return func() {}, fmt.Errorf("copy multipart part: %w", cerr)
		}
	}
	if err := mw.Close(); err != nil {
		remove()
		return func() {}, fmt.Errorf("close multipart writer: %w", err)
	}
	// Close/remove the old spooled body now that we've replaced it.
	_ = r.Body.Close()
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		remove()
		return func() {}, fmt.Errorf("rewind multipart rewrite: %w", err)
	}
	info, err := tmp.Stat()
	if err != nil {
		remove()
		return func() {}, fmt.Errorf("stat multipart rewrite: %w", err)
	}
	r.Body = &tempFileBody{File: tmp, path: tmpName}
	r.ContentLength = info.Size()
	r.GetBody = nil
	r.Header.Set("Content-Type", mw.FormDataContentType())
	return cleanup, nil
}

type tempFileBody struct {
	*os.File
	path   string
	closed bool
}

func (b *tempFileBody) Close() error {
	var err error
	if !b.closed {
		b.closed = true
		err = b.File.Close()
		_ = os.Remove(b.path)
	}
	return err
}

func decodeJSON(data []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON")
		}
		return err
	}
	return nil
}
