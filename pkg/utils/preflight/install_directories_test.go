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

func TestInstallDirectoriesProtectRuntimeAndCleanup(t *testing.T) {
	for _, name := range []string{"missing siblings", "equal dedicated roots", "runtime under cleanup root",
		"cleanup under runtime root", "kubelet under cleanup root", "configured runtime link"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			runtime := filepath.Join(root, "runtime")
			kubelet := filepath.Join(root, "kubelet")
			dirs := InstallDirectories{Kubernetes: filepath.Join(root, "kubernetes"),
				Kubelet: []string{kubelet}, Containerd: runtime,
				RuntimeRoots: []string{runtime}, CleanupRoots: []string{filepath.Join(root, "cni")}}
			require.NoError(t, os.Mkdir(runtime, 0700))
			sentinel := filepath.Join(runtime, ".image-data")
			require.NoError(t, os.WriteFile(sentinel, []byte("keep runtime data"), 0600))
			switch name {
			case "missing siblings":
				dirs.Kubelet = []string{filepath.Join(root, "fresh", "kubelet"), filepath.Join(root, "fresh", "kubelet2")}
				dirs.Etcd = filepath.Join(root, "fresh", "etcd")
			case "equal dedicated roots":
				dirs.Etcd = kubelet
			case "runtime under cleanup root":
				dirs.Containerd = filepath.Join(dirs.CleanupRoots[0], "runtime")
			case "cleanup under runtime root":
				dirs.CleanupRoots[0] = filepath.Join(runtime, "cni")
			case "kubelet under cleanup root":
				dirs.Kubelet[0] = filepath.Join(dirs.CleanupRoots[0], "kubelet")
			case "configured runtime link":
				dirs.Containerd = filepath.Join(root, "alias")
				require.NoError(t, os.Symlink(runtime, dirs.Containerd))
			}
			err := dirs.Check()
			switch name {
			case "missing siblings":
				require.NoError(t, err)
				require.NoDirExists(t, filepath.Join(root, "fresh"))
			case "configured runtime link":
				require.Error(t, err)
				require.Contains(t, err.Error(), "link")
			default:
				require.Error(t, err)
				require.Contains(t, err.Error(), "overlap")
			}
			got, err := os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, "keep runtime data", string(got))
			require.NoDirExists(t, dirs.Kubernetes)
		})
	}
}
