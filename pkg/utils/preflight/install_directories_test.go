package preflight

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInstallDirectories(t *testing.T) {
	for _, name := range []string{"missing", "empty after reset", "hidden kubelet file", "custom kubelet data", "etcd data", "unreadable",
		"nonempty tmp", "foreign Kubernetes config", "file", "symlink", "symlink ancestor", "shared root", "parent overlap", "runtime overlap"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			dirs := InstallDirectories{Kubernetes: filepath.Join(root, "kubernetes"),
				Kubelet: []string{filepath.Join(root, "kubelet"), filepath.Join(root, "custom-kubelet")},
				Etcd:    filepath.Join(root, "etcd"), Containerd: filepath.Join(root, "containerd")}
			sentinel := filepath.Join(dirs.Containerd, "image-data")
			const marker = "unchanged confidential data"
			write := func(path string) {
				t.Helper()
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
				require.NoError(t, os.WriteFile(path, []byte(marker), 0600))
			}
			write(sentinel)
			var blocked string
			switch name {
			case "missing":
			case "empty after reset":
				for _, path := range []string{dirs.Kubelet[0], dirs.Kubelet[1], dirs.Etcd, filepath.Join(dirs.Kubernetes, "manifests"),
					filepath.Join(dirs.Kubernetes, "pki"), filepath.Join(dirs.Kubernetes, "tmp")} {
					require.NoError(t, os.MkdirAll(path, 0700))
				}
			case "hidden kubelet file", "custom kubelet data", "etcd data", "nonempty tmp":
				blocked = map[string]string{"hidden kubelet file": dirs.Kubelet[0], "custom kubelet data": dirs.Kubelet[1],
					"etcd data": dirs.Etcd, "nonempty tmp": filepath.Join(dirs.Kubernetes, "tmp")}[name]
				sentinel = filepath.Join(blocked, ".existing")
				write(sentinel)
			case "foreign Kubernetes config":
				blocked = filepath.Join(dirs.Kubernetes, "admin.conf")
				sentinel = blocked
				write(sentinel)
			case "unreadable":
				blocked = dirs.Kubelet[0]
				require.NoError(t, os.Mkdir(blocked, 0000))
				t.Cleanup(func() { require.NoError(t, os.Chmod(blocked, 0700)) })
			case "file":
				blocked = dirs.Kubelet[0]
				write(blocked)
			case "symlink", "symlink ancestor":
				blocked = dirs.Kubelet[0]
				require.NoError(t, os.Symlink(dirs.Containerd, blocked))
				if name == "symlink ancestor" {
					dirs.Kubelet[0] = filepath.Join(blocked, "not-created")
				}
			case "shared root":
				dirs.Kubelet[0], blocked = "/srv", "/srv"
			case "parent overlap":
				dirs.Etcd, blocked = filepath.Join(dirs.Kubelet[0], "etcd"), dirs.Kubelet[0]
			case "runtime overlap":
				dirs.Kubelet[0], blocked = filepath.Join(dirs.Containerd, "kubelet"), dirs.Containerd
			}
			err := dirs.Check()
			if blocked == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), blocked)
				require.NotContains(t, err.Error(), marker)
			}
			got, err := os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, marker, string(got))
			if name == "missing" {
				require.NoDirExists(t, dirs.Kubernetes)
				require.NoDirExists(t, dirs.Kubelet[0])
				require.NoDirExists(t, dirs.Etcd)
			}
		})
	}
}

func TestInstallDirectoryAliases(t *testing.T) {
	for _, name := range []string{"independent nonempty runtime alias", "runtime leaf alias", "runtime parent alias", "missing runtime suffix", "missing kubelet suffix",
		"reverse runtime alias", "reverse cleanup alias", "runtime under cleanup root", "kubelet under cleanup root"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			runtime := filepath.Join(root, "runtime")
			kubelet := filepath.Join(root, "kubelet")
			alias := filepath.Join(root, "alias")
			require.NoError(t, os.Mkdir(runtime, 0700))
			require.NoError(t, os.Mkdir(kubelet, 0700))
			sentinel := filepath.Join(runtime, ".image-data")
			require.NoError(t, os.WriteFile(sentinel, []byte("keep runtime data"), 0600))
			dirs := InstallDirectories{Kubernetes: filepath.Join(root, "kubernetes"), Kubelet: []string{kubelet}, Containerd: runtime}
			switch name {
			case "independent nonempty runtime alias":
				require.NoError(t, os.Symlink(runtime, alias))
				dirs.Containerd = alias
			case "runtime leaf alias":
				require.NoError(t, os.Symlink("kubelet", alias))
				dirs.Containerd = alias
			case "runtime parent alias":
				require.NoError(t, os.Symlink(".", alias))
				dirs.Containerd = filepath.Join(alias, "kubelet")
			case "missing runtime suffix":
				require.NoError(t, os.Symlink(kubelet, alias))
				dirs.Containerd = filepath.Join(alias, "missing", "runtime")
			case "missing kubelet suffix":
				require.NoError(t, os.Symlink(".", alias))
				dirs.Containerd = filepath.Join(alias, "kubelet")
				dirs.Kubelet[0] = filepath.Join(kubelet, "missing")
			case "reverse runtime alias":
				require.NoError(t, os.Symlink(kubelet, alias))
				dirs.RuntimeRoots = []string{alias}
			case "reverse cleanup alias":
				require.NoError(t, os.Symlink(runtime, alias))
				dirs.CleanupRoots = []string{alias}
			case "runtime under cleanup root":
				dirs.Containerd = filepath.Join(root, "calico", "runtime")
				dirs.CleanupRoots = []string{filepath.Join(root, "calico")}
			case "kubelet under cleanup root":
				dirs.Kubelet[0] = filepath.Join(root, "cni", "kubelet")
				dirs.CleanupRoots = []string{filepath.Join(root, "cni")}
			}
			err := dirs.Check()
			if name == "independent nonempty runtime alias" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), "overlap")
				require.NotContains(t, err.Error(), "keep runtime data")
			}
			got, err := os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, "keep runtime data", string(got))
			require.NoDirExists(t, dirs.Kubernetes)
		})
	}
}

func TestInstallDirectoryIdentityOverlap(t *testing.T) {
	info, err := os.Lstat(t.TempDir())
	require.NoError(t, err)
	first := directoryLocation{path: "/fixture/a", resolved: "/fixture/a", entries: []os.FileInfo{info}, root: info}
	same := directoryLocation{path: "/fixture/b", resolved: "/fixture/b", entries: []os.FileInfo{info}, root: info}
	below := directoryLocation{path: "/fixture/c/missing", resolved: "/fixture/c/missing", entries: []os.FileInfo{info}}
	sibling := directoryLocation{path: "/fixture/c/other", resolved: "/fixture/c/other", entries: []os.FileInfo{info}}
	require.True(t, first.overlaps(same))
	require.True(t, first.overlaps(below))
	require.True(t, below.overlaps(first))
	require.False(t, below.overlaps(sibling), "a shared existing parent is insufficient")
}

func TestMissingInstallDirectoriesUnderAliasedParents(t *testing.T) {
	firstParent, secondParent := t.TempDir(), t.TempDir()
	for _, tc := range []struct {
		name, first, second  string
		sameParent, overlaps bool
	}{
		{"same name", "new", "new", true, true},
		{"nested", "new", "new/data", true, true},
		{"reverse nested", "new/data", "new", true, true},
		{"multiple missing components", "outer/new", "outer/new/data", true, true},
		{"siblings", "outer/first", "outer/second", true, false},
		{"common spelling prefix", "new", "new2", true, false},
		{"different parents", "outer/new", "outer/new", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, err := locateDirectory(filepath.Join(firstParent, tc.first), false)
			require.NoError(t, err)
			second, err := locateDirectory(filepath.Join(secondParent, tc.second), false)
			require.NoError(t, err)
			require.Nil(t, first.root)
			require.Nil(t, second.root)
			require.False(t, os.SameFile(first.entries[0], second.entries[0]))
			if tc.sameParent {
				// Model a directory visible under two different paths without mounting either path.
				second.entries[0] = first.entries[0]
			}
			require.Equal(t, tc.overlaps, first.overlaps(second))
		})
	}
}

func TestMissingInstallDirectorySuffixAfterLinkResolution(t *testing.T) {
	root := t.TempDir()
	storage := filepath.Join(root, "storage")
	require.NoError(t, os.Mkdir(storage, 0700))
	alias := filepath.Join(t.TempDir(), "alias")
	require.NoError(t, os.Symlink(root, alias))
	first, err := locateDirectory(filepath.Join(alias, "storage", "new", "data"), true)
	require.NoError(t, err)
	second, err := locateDirectory(filepath.Join(t.TempDir(), "new"), false)
	require.NoError(t, err)
	require.Nil(t, first.root)
	require.Nil(t, second.root)
	require.Equal(t, filepath.Join(storage, "new", "data"), first.resolved)
	storageInfo, err := os.Lstat(storage)
	require.NoError(t, err)
	require.True(t, os.SameFile(storageInfo, first.entries[0]))
	second.entries[0] = first.entries[0]
	require.True(t, first.overlaps(second))
}
