package k8s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/kubeclipper/kubeclipper/pkg/agent/config"
	"github.com/kubeclipper/kubeclipper/pkg/component"
	"github.com/kubeclipper/kubeclipper/pkg/logger"
	bs "github.com/kubeclipper/kubeclipper/pkg/simple/backupstore"
	"github.com/kubeclipper/kubeclipper/pkg/utils/cmdutil"
	"github.com/kubeclipper/kubeclipper/pkg/utils/netutil"
	"github.com/kubeclipper/kubeclipper/pkg/utils/sysutil"
)

const recoveryPending = ".kc-recovery.pending"

const recoveryControlPlane = "^(etcd|kube-apiserver|kube-controller-manager|kube-scheduler)$"

type recoveryHost struct {
	run    func(context.Context, string, ...string) (string, error)
	lookup func(string) (string, error)
	member func() (string, string, error)
	poll   func(context.Context, func() (bool, error)) error
}

func (stepper *Recovery) installRecovery(ctx context.Context, opts component.Options) error {
	return stepper.runRecovery(ctx, opts, recoveryHost{
		run: func(ctx context.Context, name string, args ...string) (string, error) {
			command, err := cmdutil.RunCmdWithContext(ctx, false, name, args...)
			if err != nil {
				if command != nil && strings.TrimSpace(command.StdErr()) != "" {
					err = fmt.Errorf("%w: %s", err, strings.TrimSpace(command.StdErr()))
				}
				return "", errors.Join(err, ctx.Err())
			}
			return command.StdOut(), nil
		},
		lookup: exec.LookPath,
		member: func() (string, string, error) {
			host, err := sysutil.HostInfo()
			if err != nil {
				return "", "", err
			}
			agent, err := config.TryLoadFromDisk()
			if err != nil {
				return "", "", err
			}
			ip, err := netutil.GetDefaultIP(true, agent.IPDetect)
			if err != nil {
				return "", "", err
			}
			return host.Hostname, ip.String(), nil
		},
		poll: pollRecovery,
	})
}

func (stepper *Recovery) runRecovery(ctx context.Context, opts component.Options, host recoveryHost) (err error) {
	if err := ctx.Err(); err != nil || opts.DryRun {
		return err
	}
	if err := stepper.Validate(); err != nil {
		return err
	}
	if err := stepper.checkRecoveryPaths(); err != nil {
		return err
	}

	manifestParent := filepath.Dir(stepper.ManifestsYaml)
	parent, err := os.Open(manifestParent)
	if err != nil {
		return fmt.Errorf("open recovery lock directory: %w", err)
	}
	defer parent.Close()
	if err := unix.Flock(int(parent.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lock recovery directory %q: %w", manifestParent, err)
	}
	pending := filepath.Join(manifestParent, recoveryPending)
	if _, err := os.Lstat(pending); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return fmt.Errorf("check recovery marker %q: %w", pending, err)
		}
		return fmt.Errorf("unresolved recovery at %q requires operator coordination", pending)
	}

	manifests, err := recoveryDirectory(stepper.ManifestsYaml)
	if err != nil {
		return err
	}
	for _, name := range []string{"etcd", "kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		if err := recoveryFile(filepath.Join(stepper.ManifestsYaml, name+".yaml")); err != nil {
			return err
		}
	}
	original, err := recoveryDirectory(stepper.EtcdDataDir)
	if err != nil {
		return err
	}
	if err := recoveryDatabase(stepper.EtcdDataDir); err != nil {
		return err
	}
	name, ip, err := host.member()
	if err != nil {
		return fmt.Errorf("identify local etcd member: %w", err)
	}
	peers, endpoints, err := stepper.recoveryMembers(name, ip)
	if err != nil {
		return err
	}
	tools := make(map[string]string, 4)
	for _, name := range []string{"etcdutl", "crictl", "etcdctl", "systemctl"} {
		tool, err := host.lookup(name)
		if err != nil {
			return fmt.Errorf("find recovery tool %s: %w", name, err)
		}
		tools[name] = tool
	}
	if _, err := stepper.Download(ctx, opts); err != nil {
		return fmt.Errorf("download and verify recovery snapshot: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	etcdSlot, err := os.MkdirTemp(filepath.Dir(stepper.EtcdDataDir), ".kc-recovery-")
	if err != nil {
		return fmt.Errorf("create etcd staging directory: %w", err)
	}
	keep := false
	defer func() {
		if !keep {
			err = errors.Join(err, os.RemoveAll(etcdSlot))
		}
	}()
	replacement := filepath.Join(etcdSlot, "replacement")
	savedEtcd := filepath.Join(etcdSlot, "original")
	snapshot := filepath.Join(stepper.RestoreDir, filepath.Base(stepper.BackupFileName))
	if _, err := host.run(ctx, tools["etcdutl"], "snapshot", "restore", snapshot,
		"--name", name, "--initial-cluster", strings.Join(peers, ","),
		"--initial-cluster-token", "etcd-cluster",
		"--initial-advertise-peer-urls", recoveryURL(ip, "2380"), "--data-dir", replacement); err != nil {
		return fmt.Errorf("restore snapshot to staging: %w", err)
	}
	restored, err := recoveryDirectory(replacement)
	if err != nil {
		return err
	}
	if err := recoveryDatabase(replacement); err != nil {
		return err
	}

	manifestSlot, err := os.MkdirTemp(manifestParent, ".kc-recovery-")
	if err != nil {
		return fmt.Errorf("create manifest staging directory: %w", err)
	}
	defer func() {
		if !keep {
			err = errors.Join(err, os.Remove(manifestSlot))
		}
	}()
	savedManifests := filepath.Join(manifestSlot, "original")
	if err := ctx.Err(); err != nil {
		return err
	}
	marker, err := os.OpenFile(pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("reserve recovery marker %q: %w", pending, err)
	}
	_, writeErr := fmt.Fprintf(marker, "manifests=%s\nsaved_manifests=%s\netcd=%s\nsaved_etcd=%s\nreplacement=%s\n",
		stepper.ManifestsYaml, savedManifests, stepper.EtcdDataDir, savedEtcd, replacement)
	if err := errors.Join(writeErr, marker.Sync(), marker.Close(), parent.Sync()); err != nil {
		return fmt.Errorf("write recovery marker %q: %w", pending, errors.Join(err, os.Remove(pending)))
	}

	stage := "hide manifests"
	defer func() {
		if err != nil && keep {
			err = fmt.Errorf("recovery stage %s failed; reconcile marker %q (manifests %q or %q; etcd %q; original etcd %q; staged etcd %q): %w",
				stage, pending, stepper.ManifestsYaml, savedManifests, stepper.EtcdDataDir, savedEtcd, replacement, err)
		}
	}()
	moved, err := moveRecoveryDirectory(ctx, stepper.ManifestsYaml, savedManifests, manifests)
	if err != nil && !moved {
		// Permit a retry only when the original is still live and our destination is absent.
		_, savedErr := os.Lstat(savedManifests)
		if sameRecoveryDirectory(stepper.ManifestsYaml, manifests) == nil && errors.Is(savedErr, os.ErrNotExist) {
			return errors.Join(err, os.Remove(pending))
		}
	}
	keep = true
	if err != nil {
		return err
	}
	stage = "wait for local control plane to stop"
	if err := host.poll(ctx, func() (bool, error) { return recoveryControlPlaneStopped(ctx, host, tools["crictl"]) }); err != nil {
		return err
	}
	stage = "save original etcd"
	if _, err := moveRecoveryDirectory(ctx, stepper.EtcdDataDir, savedEtcd, original); err != nil {
		return err
	}
	stage = "install restored etcd"
	if _, err := moveRecoveryDirectory(ctx, replacement, stepper.EtcdDataDir, restored); err != nil {
		return err
	}
	stage = "publish manifests"
	if err := sameRecoveryDirectory(stepper.EtcdDataDir, restored); err != nil {
		return err
	}
	if _, err := moveRecoveryDirectory(ctx, savedManifests, stepper.ManifestsYaml, manifests); err != nil {
		return err
	}
	stage = "verify etcd endpoints"
	pki := filepath.Join(filepath.Dir(stepper.ManifestsYaml), "pki", "etcd")
	if err := host.poll(ctx, func() (bool, error) {
		_, err := host.run(ctx, tools["etcdctl"], "--endpoints="+strings.Join(endpoints, ","),
			"--cacert="+filepath.Join(pki, "ca.crt"), "--cert="+filepath.Join(pki, "server.crt"),
			"--key="+filepath.Join(pki, "server.key"), "endpoint", "health")
		// Retry only exit status 1, which etcdctl returns for unhealthy endpoints.
		// Return other command failures immediately.
		var exit *exec.ExitError
		return errors.As(err, &exit) && exit.ExitCode() == 1, err
	}); err != nil {
		return err
	}
	stage = "verify kubelet"
	status, err := host.run(ctx, tools["systemctl"], "is-active", "kubelet")
	if err != nil {
		return err
	}
	if strings.TrimSpace(status) != "active" {
		return fmt.Errorf("kubelet is not active")
	}
	stage = "complete"
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Remove(manifestSlot); err != nil {
		return err
	}
	if err := os.Remove(pending); err != nil {
		return err
	}
	logger.Infof("recovery completed; original etcd retained at %q", savedEtcd)
	return nil
}

func (stepper *Recovery) checkRecoveryPaths() error {
	paths := []string{stepper.ManifestsYaml, stepper.EtcdDataDir, stepper.RestoreDir}
	for i, path := range paths {
		if !filepath.IsAbs(path) || path == "/" || filepath.Clean(path) != path {
			return fmt.Errorf("recovery path %q must be a dedicated absolute path", path)
		}
		for _, other := range paths[:i] {
			if recoveryPathsOverlap(path, other) {
				return fmt.Errorf("recovery paths %q and %q overlap", path, other)
			}
		}
		if err := checkRecoveryAncestors(path); err != nil {
			return err
		}
	}
	if stepper.StoreType != bs.S3Storage {
		root, key := stepper.BackupPointRootDir, stepper.BackupFileName
		if !filepath.IsAbs(root) || !filepath.IsLocal(key) {
			return fmt.Errorf("invalid filesystem backup source")
		}
		source := filepath.Join(root, key)
		for _, live := range paths[:2] {
			if recoveryPathsOverlap(source, live) {
				return fmt.Errorf("backup source %q overlaps live recovery path %q", source, live)
			}
		}
		if err := checkRecoveryAncestors(filepath.Dir(source)); err != nil {
			return err
		}
	}
	return nil
}

func recoveryPathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func checkRecoveryAncestors(path string) error {
	for ; path != "/"; path = filepath.Dir(path) {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("recovery path %q is not an ordinary directory", path)
		}
	}
	return nil
}

func recoveryDirectory(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("recovery path %q is not an ordinary directory", path)
	}
	return info, nil
}

func recoveryFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 {
		return fmt.Errorf("recovery file %q must be a nonempty regular file", path)
	}
	return nil
}

func recoveryDatabase(path string) error {
	for _, name := range []string{"member", "member/snap", "member/wal"} {
		if _, err := recoveryDirectory(filepath.Join(path, name)); err != nil {
			return err
		}
	}
	return recoveryFile(filepath.Join(path, "member", "snap", "db"))
}

func sameRecoveryDirectory(path string, expected os.FileInfo) error {
	current, err := recoveryDirectory(path)
	if err != nil {
		return err
	}
	if !os.SameFile(expected, current) {
		return fmt.Errorf("recovery directory %q changed", path)
	}
	return nil
}

// moveRecoveryDirectory reports whether a rename took place even if syncing it fails.
func moveRecoveryDirectory(ctx context.Context, from, to string, expected os.FileInfo) (bool, error) {
	if err := sameRecoveryDirectory(from, expected); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE); err != nil {
		return false, &os.LinkError{Op: "rename without replacement", Old: from, New: to, Err: err}
	}
	for _, path := range []string{filepath.Dir(from), filepath.Dir(to)} {
		dir, err := os.Open(path)
		if err != nil {
			return true, err
		}
		if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
			return true, err
		}
	}
	return true, nil
}

func recoveryURL(ip, port string) string {
	return "https://" + net.JoinHostPort(ip, port)
}

func (stepper *Recovery) recoveryMembers(localName, localIP string) (peers, endpoints []string, err error) {
	if len(stepper.NodeNameList) != len(stepper.NodeIPList) {
		return nil, nil, fmt.Errorf("etcd member names and addresses differ in count")
	}
	local := false
	names, addresses := map[string]bool{}, map[string]bool{}
	for i, name := range stepper.NodeNameList {
		ip := stepper.NodeIPList[i]
		address, err := netip.ParseAddr(ip)
		if err != nil || !address.Is4() || name == "" || strings.ContainsAny(name, ",= \t\r\n") || names[name] || addresses[ip] {
			return nil, nil, fmt.Errorf("invalid etcd member name or address at index %d", i)
		}
		names[name], addresses[ip] = true, true
		local = local || (name == localName && ip == localIP)
		peers = append(peers, name+"="+recoveryURL(ip, "2380"))
		endpoints = append(endpoints, recoveryURL(ip, "2379"))
	}
	if !local {
		return nil, nil, fmt.Errorf("local etcd member %q at %q is absent from the recovery plan", localName, localIP)
	}
	return peers, endpoints, nil
}

func recoveryControlPlaneStopped(ctx context.Context, host recoveryHost, crictl string) (retry bool, err error) {
	raw, err := host.run(ctx, crictl, "--runtime-endpoint", "unix:///run/containerd/containerd.sock",
		"ps", "-a", "--name", recoveryControlPlane, "-o", "json")
	if err != nil {
		return false, err
	}
	var result struct {
		Containers []struct {
			Metadata struct{ Name string }
			Labels   map[string]string
			State    string
		}
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return false, fmt.Errorf("decode containerd inventory: %w", err)
	}
	if result.Containers == nil {
		return false, fmt.Errorf("containerd inventory is missing a containers array")
	}
	var running error
	for _, c := range result.Containers {
		namespace := c.Labels["io.kubernetes.pod.namespace"]
		if namespace != "kube-system" && namespace != "" {
			continue
		}
		switch c.State {
		case "CONTAINER_EXITED":
		case "CONTAINER_RUNNING":
			running = fmt.Errorf("control-plane container %q has not stopped", c.Metadata.Name)
		default:
			return false, fmt.Errorf("control-plane container %q has unexpected state %q", c.Metadata.Name, c.State)
		}
	}
	return running != nil, running
}

func pollRecovery(ctx context.Context, check func() (retry bool, err error)) error {
	var lastErr error
	for ctx.Err() == nil {
		retry, err := check()
		if !retry {
			return errors.Join(err, ctx.Err())
		}
		lastErr = err
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	return errors.Join(ctx.Err(), lastErr)
}
