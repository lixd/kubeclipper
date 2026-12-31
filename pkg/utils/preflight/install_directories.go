package preflight

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const InstallDirectoriesCheck = "installDirectories"

// InstallDirectories distinguishes fresh Kubernetes paths from the retained runtime root.
type InstallDirectories struct {
	Kubernetes   string   `json:"kubernetes"`
	Kubelet      []string `json:"kubelet"`
	Etcd         string   `json:"etcd,omitempty"`
	Containerd   string   `json:"containerd,omitempty"`
	RuntimeRoots []string `json:"runtimeRoots,omitempty"`
	CleanupRoots []string `json:"cleanupRoots,omitempty"`
}

// Check reads the dedicated paths without writing to them.
func (dirs InstallDirectories) Check() error {
	if len(dirs.Kubelet) == 0 || len(dirs.Kubelet) > 2 {
		return fmt.Errorf("expected the default and optionally a custom kubelet directory")
	}
	paths := append([]string{dirs.Kubernetes}, dirs.Kubelet...)
	if dirs.Etcd != "" {
		paths = append(paths, dirs.Etcd)
	}
	runtime := slices.Clone(dirs.RuntimeRoots)
	if dirs.Containerd != "" {
		runtime = append(runtime, dirs.Containerd)
	}
	protected := slices.Concat(runtime, dirs.CleanupRoots)
	for _, path := range protected {
		if err := checkDedicatedPath(path); err != nil {
			return err
		}
		if _, err := inspectDirectory(path); err != nil {
			return err
		}
	}
	for _, path := range runtime {
		if err := checkOverlap(path, dirs.CleanupRoots); err != nil {
			return err
		}
	}
	for _, path := range paths {
		if err := checkDedicatedPath(path); err != nil {
			return err
		}
		if err := checkOverlap(path, protected); err != nil {
			return err
		}
		protected = append(protected, path)
	}
	for _, path := range paths {
		if err := checkInstallDirectory(path, path == dirs.Kubernetes); err != nil {
			return err
		}
	}
	return nil
}

func checkDedicatedPath(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return fmt.Errorf("installation directory %q must be an absolute, dedicated path", path)
	}
	switch path {
	case "/etc", "/var", "/usr", "/opt", "/run", "/tmp", "/data", "/mnt", "/srv", "/root", "/home", "/proc", "/sys", "/dev",
		"/var/lib", "/var/run", "/var/log", "/usr/lib", "/usr/local", "/usr/bin", "/usr/share", "/opt/bin", "/etc/systemd", "/etc/ssl":
		return fmt.Errorf("installation directory %s is shared", path)
	}
	return nil
}

// inspectDirectory rejects links and non-directory components even when the
// uncreated path's nearest existing parent is itself a link.
func inspectDirectory(path string) (os.FileInfo, error) {
	var root os.FileInfo
	for current := path; current != "/"; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("inspect installation directory %s: %w", path, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("installation directory %s has a link or non-directory component %s", path, current)
		}
		if current == path {
			root = info
		}
	}
	return root, nil
}

func checkOverlap(path string, others []string) error {
	for _, other := range others {
		if path == other || strings.HasPrefix(path, other+"/") || strings.HasPrefix(other, path+"/") {
			return fmt.Errorf("install directories %s and %s overlap", path, other)
		}
	}
	return nil
}

func checkInstallDirectory(path string, kubernetesConfig bool) error {
	info, err := inspectDirectory(path)
	if err != nil || info == nil {
		return err
	}
	if mode := info.Mode().Perm(); mode&0444 == 0 || mode&0111 == 0 {
		return fmt.Errorf("installation directory %s is unreadable", path)
	}
	dir, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open installation directory %s: %w", path, err)
	}
	defer dir.Close()
	limit := 1
	if kubernetesConfig {
		// A fourth entry is sufficient to disprove the three allowed names.
		limit = 4
	}
	entries, err := dir.ReadDir(limit)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read installation directory %s: %w", path, err)
	}
	if !kubernetesConfig && len(entries) != 0 {
		return fmt.Errorf("installation directory %s must be empty", path)
	}
	for _, entry := range entries {
		child := filepath.Join(path, entry.Name())
		switch entry.Name() {
		case "manifests", "pki", "tmp":
			if err := checkInstallDirectory(child, false); err != nil {
				return err
			}
		default:
			return fmt.Errorf("installation directory %s already contains %s", path, child)
		}
	}
	return nil
}
