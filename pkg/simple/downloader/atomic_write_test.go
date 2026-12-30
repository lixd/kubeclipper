package downloader

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestAtomicWriteContextKeepsPreviousFileOnFailure(t *testing.T) {
	writeErr := errors.New("write failed")
	for _, tc := range []struct {
		name      string
		preCancel bool
		err       error
		want      error
	}{
		{name: "pre-canceled", preCancel: true, want: context.Canceled},
		{name: "canceled before publication", want: context.Canceled},
		{name: "write failure takes precedence", err: writeErr, want: writeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "snapshot.db")
			if err := os.WriteFile(path, []byte("old snapshot"), 0640); err != nil {
				t.Fatal(err)
			}
			before, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.preCancel {
				cancel()
			}
			called := false
			err = AtomicWriteContext(ctx, path, 0600, func(w io.Writer) error {
				called = true
				if _, err := io.WriteString(w, "partial replacement"); err != nil {
					return err
				}
				cancel()
				return tc.err
			})
			if !errors.Is(err, tc.want) || called == tc.preCancel {
				t.Fatalf("write error = %v, want %v; callback called = %t", err, tc.want, called)
			}
			data, err := os.ReadFile(path)
			if err != nil || string(data) != "old snapshot" {
				t.Fatalf("previous bytes = %q, error = %v", data, err)
			}
			after, err := os.Stat(path)
			if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
				t.Fatalf("the previous file was replaced or changed: %v", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
				t.Fatalf("unexpected files after failed write: %v, error = %v", entries, err)
			}
		})
	}
}
