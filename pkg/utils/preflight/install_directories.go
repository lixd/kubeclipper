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

// Check reads the dedicated paths at admission. Mount aliases are compared by visible directory identity.
func (dirs InstallDirectories) Check() error {
	if len(dirs.Kubelet) == 0 || len(dirs.Kubelet) > 2 {
		return fmt.Errorf("expected the default and optionally a custom kubelet directory")
	}
	paths := append([]string{dirs.Kubernetes}, dirs.Kubelet...)
	if dirs.Etcd != "" {
		paths = append(paths, dirs.Etcd)
	}
	runtime, err := locateProtectedDirectories(dirs.RuntimeRoots)
	if err != nil {
		return err
	}
	cleanup, err := locateProtectedDirectories(dirs.CleanupRoots)
	if err != nil {
		return err
	}
	if dirs.Containerd != "" {
		if err := checkDedicatedPath(dirs.Containerd); err != nil {
			return err
		}
		location, locateErr := locateDirectory(dirs.Containerd, true)
		if locateErr != nil {
			return locateErr
		}
		if err := checkDedicatedPath(location.resolved); err != nil {
			return err
		}
		runtime = append(runtime, location)
	}
	for _, path := range runtime {
		if err := path.checkOverlap(cleanup); err != nil {
			return err
		}
	}
	protected := append(runtime, cleanup...)
	var dedicated []directoryLocation
	for _, path := range paths {
		if err := checkDedicatedPath(path); err != nil {
			return err
		}
		location, locateErr := locateDirectory(path, false)
		if locateErr != nil {
			return locateErr
		}
		if err := location.checkOverlap(protected); err != nil {
			return err
		}
		protected = append(protected, location)
		dedicated = append(dedicated, location)
	}
	for _, location := range dedicated {
		if err := checkInstallDirectory(location, location.path == dirs.Kubernetes); err != nil {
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

type directoryLocation struct {
	path          string
	resolved      string
	root          os.FileInfo
	entries       []os.FileInfo // Existing directory components, nearest first.
	missingSuffix string        // Relative to entries[0] when the root is missing.
}

func locateProtectedDirectories(paths []string) ([]directoryLocation, error) {
	locations := make([]directoryLocation, 0, len(paths))
	for _, path := range paths {
		if err := checkDedicatedPath(path); err != nil {
			return nil, err
		}
		location, err := locateDirectory(path, true)
		if err != nil {
			return nil, err
		}
		locations = append(locations, location)
	}
	return locations, nil
}

func locateDirectory(path string, allowLinks bool) (directoryLocation, error) {
	location := directoryLocation{path: path, resolved: path}
	// Include the filesystem root when it is the nearest existing directory.
	for current := path; current != "/" || len(location.entries) == 0; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if current != "/" && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return directoryLocation{}, fmt.Errorf("inspect installation directory %s: %w", path, err)
		}
		if allowLinks && info.Mode()&os.ModeSymlink != 0 {
			target, resolveErr := filepath.EvalSymlinks(current)
			if resolveErr != nil {
				return directoryLocation{}, fmt.Errorf("resolve protected directory %s: %w", path, resolveErr)
			}
			// Resolve the existing link without requiring the suffix to exist.
			resolved := filepath.Join(target, strings.TrimPrefix(path, current))
			location, err = locateDirectory(resolved, false)
			location.path = path
			return location, err
		}
		if !info.IsDir() {
			return directoryLocation{}, fmt.Errorf("installation directory %s has a link or non-directory component %s", path, current)
		}
		if current == path {
			location.root = info
		} else if len(location.entries) == 0 {
			location.missingSuffix = strings.TrimPrefix(path, strings.TrimSuffix(current, "/")+"/")
		}
		location.entries = append(location.entries, info)
		if current == "/" {
			break
		}
	}
	return location, nil
}

func (location directoryLocation) checkOverlap(others []directoryLocation) error {
	for _, other := range others {
		if location.overlaps(other) {
			return fmt.Errorf("install directories %s (%s) and %s (%s) overlap", location.path, location.resolved, other.path, other.resolved)
		}
	}
	return nil
}

func (location directoryLocation) overlaps(other directoryLocation) bool {
	return pathOverlap(location.path, other.path) || pathOverlap(location.resolved, other.resolved) ||
		containsDirectory(other.entries, location.root) || containsDirectory(location.entries, other.root) ||
		(location.root == nil && other.root == nil && location.missingSuffix != "" && other.missingSuffix != "" &&
			os.SameFile(location.entries[0], other.entries[0]) && pathOverlap(location.missingSuffix, other.missingSuffix))
}

func pathOverlap(first, second string) bool {
	return first == second || strings.HasPrefix(first, strings.TrimSuffix(second, "/")+"/") ||
		strings.HasPrefix(second, strings.TrimSuffix(first, "/")+"/")
}

func containsDirectory(entries []os.FileInfo, root os.FileInfo) bool {
	return root != nil && slices.ContainsFunc(entries, func(entry os.FileInfo) bool { return os.SameFile(root, entry) })
}

func checkInstallDirectory(location directoryLocation, kubernetesConfig bool) error {
	if location.root == nil {
		return nil
	}
	path := location.path
	if mode := location.root.Mode().Perm(); mode&0444 == 0 || mode&0111 == 0 {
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
			childLocation, err := locateDirectory(child, false)
			if err != nil {
				return err
			}
			if err := checkInstallDirectory(childLocation, false); err != nil {
				return err
			}
		default:
			return fmt.Errorf("installation directory %s already contains %s", path, child)
		}
	}
	return nil
}
