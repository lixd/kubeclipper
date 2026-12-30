/*
 *
 *  * Copyright 2021 KubeClipper Authors.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *     http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

package backupstore

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

const fsFilename = "backup.bin"

func TestFilesystemStore_Create(t *testing.T) {
	fs := &FilesystemStore{RootDir: t.TempDir()}
	if _, err := fs.Create(); err != nil {
		t.Fatalf("fs client create failed: %v", err)
	}
}

func TestFilesystemStore_Save(t *testing.T) {
	fs := &FilesystemStore{RootDir: t.TempDir()}
	want := []byte("fs file test")
	if err := fs.Save(t.Context(), bytes.NewReader(want), fsFilename); err != nil {
		t.Fatalf("fs client save failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(fs.RootDir, fsFilename))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("saved bytes = %q, want %q", got, want)
	}
}

func TestFilesystemStore_Download(t *testing.T) {
	t.Run("copies binary data", func(t *testing.T) {
		fs := &FilesystemStore{RootDir: t.TempDir()}
		want := bytes.Repeat([]byte{0, 0x80, 0xff, '\n'}, 2049)
		if err := os.WriteFile(filepath.Join(fs.RootDir, fsFilename), want, 0400); err != nil {
			t.Fatal(err)
		}
		var got bytes.Buffer
		if err := fs.Download(t.Context(), fsFilename, &got); err != nil {
			t.Fatalf("download failed: %v", err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Errorf("downloaded bytes differ from the source (got %d bytes, want %d)", got.Len(), len(want))
		}
	})

	t.Run("missing source", func(t *testing.T) {
		fs := &FilesystemStore{RootDir: t.TempDir()}
		const sentinel = "untouched"
		got := bytes.NewBufferString(sentinel)

		err := fs.Download(t.Context(), fsFilename, got)
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("download error = %v, want %v", err, os.ErrNotExist)
		}
		if _, err := os.Lstat(filepath.Join(fs.RootDir, fsFilename)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("source should still be missing after download, Lstat error = %v", err)
		}
		if got.String() != sentinel {
			t.Errorf("writer bytes = %q, want %q", got.String(), sentinel)
		}
	})

	t.Run("returns writer error", func(t *testing.T) {
		fs := &FilesystemStore{RootDir: t.TempDir()}
		if err := os.WriteFile(filepath.Join(fs.RootDir, fsFilename), []byte("backup"), 0600); err != nil {
			t.Fatal(err)
		}
		want := errors.New("writer failed")
		if err := fs.Download(t.Context(), fsFilename, failingDownloadWriter{err: want}); !errors.Is(err, want) {
			t.Errorf("download error = %v, want %v", err, want)
		}
	})
}

type failingDownloadWriter struct {
	err error
}

func (w failingDownloadWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestFilesystemStore_Delete(t *testing.T) {
	fs := &FilesystemStore{RootDir: t.TempDir()}
	path := filepath.Join(fs.RootDir, fsFilename)
	if err := os.WriteFile(path, []byte("backup"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := fs.Delete(t.Context(), fsFilename); err != nil {
		t.Fatalf("fs client delete failed: %v", err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("source should be absent after delete, Lstat error = %v", err)
	}
	if err := fs.Delete(t.Context(), fsFilename); err != nil {
		t.Errorf("deleting an already absent backup failed: %v", err)
	}
}
