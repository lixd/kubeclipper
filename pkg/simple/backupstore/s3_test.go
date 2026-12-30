package backupstore

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

func TestObjectStoreDownloadClosesSourceAfterWriterError(t *testing.T) {
	const bucket, key = "backups", "archives/snapshot.db"
	payload := strings.Repeat("snapshot", 8192)
	body := &trackedObjectBody{Reader: strings.NewReader(payload), closed: make(chan struct{})}
	client, err := minio.New("example.invalid", &minio.Options{
		Region: "us-east-1",
		Transport: objectDownloadTransport(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodGet || r.URL.Path != "/"+bucket+"/"+key {
				return nil, errors.New("unexpected S3 request")
			}
			header := make(http.Header)
			header.Set("Content-Length", strconv.Itoa(len(payload)))
			header.Set("Last-Modified", time.Unix(1700000000, 0).UTC().Format(http.TimeFormat))
			header.Set("ETag", `"snapshot"`)
			return &http.Response{StatusCode: http.StatusOK, Header: header, Body: body, ContentLength: int64(len(payload))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}

	writeErr := errors.New("writer failed")
	writer := &downloadErrorCloser{err: writeErr}
	store := &ObjectStore{Bucket: bucket, Client: client}
	if err := store.Download(t.Context(), key, writer); !errors.Is(err, writeErr) {
		t.Fatalf("download error = %v, want writer error %v", err, writeErr)
	}
	if writer.closed {
		t.Error("download closed the caller's writer")
	}
	select {
	case <-body.closed:
	case <-time.After(time.Second):
		t.Fatal("download did not close the S3 read body after the writer failed")
	}
}

type objectDownloadTransport func(*http.Request) (*http.Response, error)

func (f objectDownloadTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type trackedObjectBody struct {
	*strings.Reader
	closed chan struct{}
}

func (b *trackedObjectBody) Close() error {
	close(b.closed)
	return nil
}

type downloadErrorCloser struct {
	err    error
	closed bool
}

func (w *downloadErrorCloser) Write([]byte) (int, error) {
	return 0, w.err
}

func (w *downloadErrorCloser) Close() error {
	w.closed = true
	return nil
}
