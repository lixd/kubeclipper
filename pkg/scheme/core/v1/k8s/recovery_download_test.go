package k8s

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	"github.com/kubeclipper/kubeclipper/pkg/simple/backupstore"
)

const recoveryTestKey = "snapshot.db"

func TestRecoveryDownloadCache(t *testing.T) {
	const snapshot = "valid snapshot"
	for _, tc := range []struct {
		name, source, previous, key string
		missing, canceled, reject   bool
	}{
		{name: "cold missing source", missing: true, reject: true},
		{name: "warm missing source", missing: true, previous: snapshot, reject: true},
		{name: "warm short prefix", source: "valid", previous: snapshot, reject: true},
		{name: "warm empty source", previous: snapshot, reject: true},
		{name: "warm corrupt source of same length", source: strings.Repeat("x", len(snapshot)), previous: snapshot, reject: true},
		{name: "warm oversized source", source: snapshot + " and extra bytes", previous: snapshot, reject: true},
		{name: "correct shorter source replaces old file", source: snapshot, previous: snapshot + " and stale bytes"},
		{name: "nested source key with local basename", source: snapshot, key: "archives/" + recoveryTestKey},
		{name: "pre-canceled request", source: snapshot, previous: "previous cache", canceled: true, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsRoot, restoreDir := t.TempDir(), t.TempDir()
			stepper := recoveryDownloadFixture(fsRoot, restoreDir, snapshot)
			if tc.key != "" {
				stepper.BackupFileName = tc.key
			}
			source := filepath.Join(fsRoot, stepper.BackupFileName)
			target := filepath.Join(restoreDir, recoveryTestKey)
			if !tc.missing {
				require.NoError(t, os.MkdirAll(filepath.Dir(source), 0700))
				writeRecoveryDownloadFixture(t, source, tc.source)
			}
			var original os.FileInfo
			if tc.previous != "" {
				original = writeRecoveryDownloadFixture(t, target, tc.previous)
			}
			ctx := t.Context()
			if tc.canceled {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}

			_, err := stepper.Download(ctx, component.Options{})
			switch {
			case tc.missing:
				assert.True(t, errors.Is(err, os.ErrNotExist), "download error = %v, want missing source", err)
			case tc.canceled:
				assert.True(t, errors.Is(err, context.Canceled), "download error = %v, want cancellation", err)
			case tc.reject:
				assert.Error(t, err)
			default:
				assert.NoError(t, err)
			}

			switch {
			case tc.reject && original == nil:
				assertRecoveryDownloadEntries(t, restoreDir)
				_, statErr := os.Lstat(target)
				assert.True(t, errors.Is(statErr, os.ErrNotExist), "cold restore target exists: %v", statErr)
			case tc.reject:
				assertRecoveryDownloadPreserved(t, target, tc.previous, original)
				assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
			default:
				got, readErr := os.ReadFile(target)
				assert.NoError(t, readErr)
				assert.Equal(t, snapshot, string(got))
				info, statErr := os.Stat(target)
				require.NoError(t, statErr)
				assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
				assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
			}
		})
	}
}

func TestRecoveryDownloadRejectsEmptyRestoreDir(t *testing.T) {
	const snapshot = "snapshot"
	fsRoot, workingDir := t.TempDir(), t.TempDir()
	t.Chdir(workingDir)
	writeRecoveryDownloadFixture(t, filepath.Join(fsRoot, recoveryTestKey), snapshot)
	sentinel := filepath.Join(workingDir, "sentinel")
	before := writeRecoveryDownloadFixture(t, sentinel, "untouched")

	stepper := recoveryDownloadFixture(fsRoot, "", snapshot)
	_, err := stepper.Download(t.Context(), component.Options{})
	assert.Error(t, err)
	assertRecoveryDownloadEntries(t, workingDir, "sentinel")
	assertRecoveryDownloadPreserved(t, sentinel, "untouched", before)
}

func TestRecoveryDownloadWriterRejectsOversizedChunkBeforeWrite(t *testing.T) {
	for _, tc := range []struct {
		name, prefix, oversize string
	}{
		{name: "first chunk too long", oversize: "abcde"},
		{name: "extra bytes after a valid prefix", prefix: "abc", oversize: "de"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dst bytes.Buffer
			w := recoveryDownloadWriter{ctx: t.Context(), dst: &dst, limit: 4}
			if tc.prefix != "" {
				n, err := w.Write([]byte(tc.prefix))
				require.NoError(t, err)
				require.Equal(t, len(tc.prefix), n)
			}

			n, err := w.Write([]byte(tc.oversize))
			assert.Error(t, err)
			assert.Zero(t, n)
			assert.Equal(t, tc.prefix, dst.String(), "oversized chunk reached the underlying writer")
			assert.Equal(t, int64(len(tc.prefix)), w.size)
		})
	}
}

func TestRecoveryDownloadSameFile(t *testing.T) {
	const snapshot, invalid = "snapshot", "bad file"
	for _, tc := range []struct {
		name, alias string
		bad, absent bool
	}{
		{name: "correct same path"},
		{name: "wrong checksum at same path", bad: true},
		{name: "correct hard link", alias: "hard"},
		{name: "correct symbolic link", alias: "symbolic"},
		{name: "wrong checksum through symbolic link", alias: "symbolic", bad: true},
		{name: "missing source at same path", absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsRoot := t.TempDir()
			restoreDir := fsRoot
			if tc.alias != "" {
				restoreDir = t.TempDir()
			}
			source := filepath.Join(fsRoot, recoveryTestKey)
			target := filepath.Join(restoreDir, recoveryTestKey)
			stepper := recoveryDownloadFixture(fsRoot, restoreDir, snapshot)
			if tc.absent {
				_, err := stepper.Download(t.Context(), component.Options{})
				assert.True(t, errors.Is(err, os.ErrNotExist), "download error = %v, want missing source", err)
				assertRecoveryDownloadEntries(t, restoreDir)
				return
			}

			contents := snapshot
			if tc.bad {
				contents = invalid
			}
			original := writeRecoveryDownloadFixture(t, source, contents)
			switch tc.alias {
			case "hard":
				require.NoError(t, os.Link(source, target))
			case "symbolic":
				require.NoError(t, os.Symlink(source, target))
			}
			originalTarget, err := os.Lstat(target)
			require.NoError(t, err)

			_, err = stepper.Download(t.Context(), component.Options{})
			if tc.bad {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			assertRecoveryDownloadPreserved(t, source, contents, original)
			targetInfo, statErr := os.Lstat(target)
			require.NoError(t, statErr)
			assert.True(t, os.SameFile(originalTarget, targetInfo), "download replaced the target entry")
			assert.Equal(t, originalTarget.Mode(), targetInfo.Mode())
			assert.True(t, originalTarget.ModTime().Equal(targetInfo.ModTime()), "download changed target mtime")
			assertRecoveryDownloadEntries(t, fsRoot, recoveryTestKey)
			assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
		})
	}
}

func TestRecoveryDownloadRejectsDifferentTargetLinks(t *testing.T) {
	const snapshot, sentinel = "snapshot", "unrelated data"
	for _, dangling := range []bool{false, true} {
		t.Run(fmt.Sprintf("dangling=%t", dangling), func(t *testing.T) {
			fsRoot, restoreDir := t.TempDir(), t.TempDir()
			stepper := recoveryDownloadFixture(fsRoot, restoreDir, snapshot)
			writeRecoveryDownloadFixture(t, filepath.Join(fsRoot, recoveryTestKey), snapshot)

			other := filepath.Join(t.TempDir(), "other")
			var original os.FileInfo
			if !dangling {
				original = writeRecoveryDownloadFixture(t, other, sentinel)
			}
			target := filepath.Join(restoreDir, recoveryTestKey)
			require.NoError(t, os.Symlink(other, target))
			before, err := os.Lstat(target)
			require.NoError(t, err)

			_, err = stepper.Download(t.Context(), component.Options{})
			assert.Error(t, err)
			if dangling {
				_, err = os.Lstat(other)
				assert.True(t, errors.Is(err, os.ErrNotExist), "download created the dangling referent")
			} else {
				assertRecoveryDownloadPreserved(t, other, sentinel, original)
			}
			after, err := os.Lstat(target)
			require.NoError(t, err)
			assert.True(t, os.SameFile(before, after), "download replaced the link")
			assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
		})
	}
}

func TestRecoveryDownloadRejectsInvalidInput(t *testing.T) {
	const snapshot = "snapshot"
	for _, tc := range []struct {
		name   string
		change func(*Recovery)
	}{
		{name: "empty filename", change: func(r *Recovery) { r.BackupFileName = "" }},
		{name: "directory key", change: func(r *Recovery) { r.BackupFileName = recoveryTestKey + "/" }},
		{name: "zero size", change: func(r *Recovery) { r.BackupFileSize = 0 }},
		{name: "invalid checksum", change: func(r *Recovery) { r.BackupFileMD5 = "bad-md5" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsRoot := t.TempDir()
			restoreDir := filepath.Join(t.TempDir(), "restore")
			stepper := recoveryDownloadFixture(fsRoot, restoreDir, snapshot)
			writeRecoveryDownloadFixture(t, filepath.Join(fsRoot, recoveryTestKey), snapshot)
			tc.change(stepper)

			_, err := stepper.Download(t.Context(), component.Options{})
			assert.Error(t, err)
			_, err = os.Lstat(restoreDir)
			assert.True(t, errors.Is(err, os.ErrNotExist), "invalid input created the restore directory")
		})
	}
}

func TestRecoveryDownloadS3Cache(t *testing.T) {
	const snapshot, bucket, key = "snapshot from S3", "backups", "archives/snapshot.db"
	for _, tc := range []struct {
		name, body        string
		truncated, reject bool
	}{
		{name: "preserve object key and use local basename", body: snapshot},
		{name: "truncated response retains old cache", body: "snapshot", truncated: true, reject: true},
		{name: "corrupt object retains old cache", body: strings.Repeat("x", len(snapshot)), reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Has("location") && strings.TrimSuffix(r.URL.Path, "/") == "/"+bucket:
					_, _ = io.WriteString(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`)
				case r.Method == http.MethodHead && strings.TrimSuffix(r.URL.Path, "/") == "/"+bucket:
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodGet && r.URL.Path == "/"+bucket+"/"+key:
					size := len(tc.body)
					if tc.truncated {
						size = len(snapshot)
					}
					w.Header().Set("Content-Length", strconv.Itoa(size))
					w.Header().Set("Last-Modified", time.Unix(1700000000, 0).UTC().Format(http.TimeFormat))
					w.Header().Set("ETag", `"snapshot"`)
					_, _ = io.WriteString(w, tc.body)
				default:
					t.Errorf("unexpected local S3 request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			restoreDir := t.TempDir()
			stepper := recoveryDownloadFixture("", restoreDir, snapshot)
			stepper.StoreType = backupstore.S3Storage
			stepper.BackupFileName = key
			stepper.Bucket = bucket
			stepper.Endpoint = strings.TrimPrefix(server.URL, "http://")
			target := filepath.Join(restoreDir, recoveryTestKey)
			const previous = "previous S3 cache"
			before := writeRecoveryDownloadFixture(t, target, previous)

			_, err := stepper.Download(t.Context(), component.Options{})
			switch {
			case tc.truncated:
				assert.True(t, errors.Is(err, io.ErrUnexpectedEOF), "download error = %v, want truncated response error", err)
			case tc.reject:
				if assert.Error(t, err) {
					assert.Contains(t, err.Error(), "MD5")
				}
			default:
				assert.NoError(t, err)
			}
			if tc.reject {
				assertRecoveryDownloadPreserved(t, target, previous, before)
			} else {
				got, readErr := os.ReadFile(target)
				assert.NoError(t, readErr)
				assert.Equal(t, snapshot, string(got))
			}
			assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
		})
	}
}

func TestRecoveryCachePrecheck(t *testing.T) {
	const snapshot = "valid snapshot"
	for _, tc := range []struct {
		name, data, message          string
		missing, directory, canceled bool
		wantErr                      error
	}{
		{name: "missing file", missing: true, wantErr: os.ErrNotExist},
		{name: "read failure", directory: true, wantErr: syscall.EISDIR},
		{name: "size mismatch", data: "short", message: "download backup file size is different from backup file size"},
		{name: "digest mismatch", data: strings.Repeat("x", len(snapshot)), message: "download backup file md5 value is different from backup file md5 value"},
		{name: "canceled", data: snapshot, canceled: true, wantErr: context.Canceled},
		{name: "valid basename", data: snapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreDir := t.TempDir()
			stepper := recoveryDownloadFixture("", restoreDir, snapshot)
			stepper.BackupFileName = "archives/" + recoveryTestKey
			target := filepath.Join(restoreDir, recoveryTestKey)
			var original os.FileInfo
			switch {
			case tc.directory:
				require.NoError(t, os.Mkdir(target, 0700))
				info, err := os.Stat(target)
				require.NoError(t, err)
				stepper.BackupFileSize = info.Size()
			case !tc.missing:
				original = writeRecoveryDownloadFixture(t, target, tc.data)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			calls := 0
			got, err := stepper.withVerifiedRecoveryCache(ctx, func() ([]byte, error) {
				calls++
				return []byte("prepared"), nil
			})
			if tc.wantErr != nil || tc.message != "" {
				require.Error(t, err)
				if tc.wantErr != nil {
					assert.True(t, errors.Is(err, tc.wantErr), "got %v, want %v", err, tc.wantErr)
				} else {
					assert.EqualError(t, err, tc.message)
				}
				assert.Zero(t, calls)
				assert.Nil(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, 1, calls)
				assert.Equal(t, []byte("prepared"), got)
			}
			if original != nil {
				assertRecoveryDownloadPreserved(t, target, tc.data, original)
			}
			if tc.missing {
				assertRecoveryDownloadEntries(t, restoreDir)
			} else {
				assertRecoveryDownloadEntries(t, restoreDir, recoveryTestKey)
			}
		})
	}
}

func recoveryDownloadFixture(fsRoot, restoreDir, expected string) *Recovery {
	return &Recovery{
		BackupPointRootDir: fsRoot,
		RestoreDir:         restoreDir,
		BackupFileName:     recoveryTestKey,
		StoreType:          backupstore.FSStorage,
		BackupFileSize:     int64(len(expected)),
		BackupFileMD5:      fmt.Sprintf("%x", md5.Sum([]byte(expected))),
	}
}

func writeRecoveryDownloadFixture(t *testing.T, path, contents string) os.FileInfo {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(contents), 0640))
	fixed := time.Unix(1700000000, 0)
	require.NoError(t, os.Chtimes(path, fixed, fixed))
	info, err := os.Stat(path)
	require.NoError(t, err)
	return info
}

func assertRecoveryDownloadPreserved(t *testing.T, path, contents string, original os.FileInfo) {
	t.Helper()
	got, err := os.ReadFile(path)
	assert.NoError(t, err)
	assert.Equal(t, contents, string(got))
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.True(t, os.SameFile(original, info), "download replaced the original inode")
	assert.Equal(t, original.Mode(), info.Mode())
	assert.True(t, original.ModTime().Equal(info.ModTime()), "download changed mtime")
}

func assertRecoveryDownloadEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	assert.ElementsMatch(t, want, names)
}
