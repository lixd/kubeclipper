package k8s

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kubeclipper/kubeclipper/pkg/component"
)

const (
	recoverySnapshot = "verified snapshot"
	recoveryDB       = "member/snap/db"
	healthyEtcd      = `[{"endpoint":"https://192.0.2.41:2379","health":true},{"endpoint":"https://192.0.2.42:2379","health":true}]`
)

func TestRecoveryCutover(t *testing.T) {
	commandFailure := errors.New("injected command failure")
	for _, tc := range []struct {
		name, failure, message, once string
		wantErr                      error
		pending, retry               bool
	}{
		{name: "dry run", failure: "dry run"},
		{name: "invalid paths", failure: "overlap", message: "overlap"},
		{name: "filesystem source overlaps live data", failure: "source overlap", message: "overlaps live recovery path"},
		{name: "already canceled", failure: "pre-canceled", wantErr: context.Canceled},
		{name: "missing snapshot", failure: "missing", wantErr: os.ErrNotExist},
		{name: "source is a directory", failure: "directory", message: "not a regular file"},
		{name: "short download", failure: "short", message: "size"},
		{name: "invalid download checksum", failure: "checksum", message: "MD5"},
		{name: "offline restore failure", failure: "restore command", wantErr: commandFailure},
		{name: "missing offline output", failure: "no output", wantErr: os.ErrNotExist},
		{name: "canceled before hiding manifests", failure: "cancel before", wantErr: context.Canceled},
		{name: "CRI command fails with empty output", failure: "cri command", once: "crictl", retry: true, wantErr: commandFailure, pending: true},
		{name: "CRI malformed output", failure: "cri malformed", once: "crictl", retry: true, message: "decode containerd inventory", pending: true},
		{name: "CRI null inventory", failure: "cri null", once: "crictl", retry: true, message: "missing a containers array", pending: true},
		{name: "control plane still running", failure: "running", message: "has not stopped", pending: true},
		{name: "canceled while waiting for stop", failure: "cancel stop", wantErr: context.Canceled, pending: true},
		{name: "etcd retention cannot overwrite existing data", failure: "save conflict", wantErr: os.ErrExist, pending: true},
		{name: "manifest destination occupied after database switch", failure: "publish conflict", wantErr: os.ErrExist, pending: true},
		{name: "running container exits and endpoint becomes healthy", failure: "startup", retry: true},
		{name: "canceled endpoint wait preserves last error", failure: "cancel health", message: "etcd not ready", wantErr: context.Canceled, pending: true, retry: true},
		{name: "endpoint command fails despite healthy output", failure: "get health", once: "etcdctl", retry: true, wantErr: commandFailure, pending: true},
		{name: "endpoint certificate exit 128 is terminal", failure: "health certificate", once: "etcdctl", retry: true, message: "open recovery TLS certificate", pending: true},
		{name: "kubelet exit failure despite active output", failure: "kubelet exit", once: "systemctl", retry: true, wantErr: commandFailure, pending: true},
		{name: "kubelet not active", failure: "kubelet inactive", once: "systemctl", retry: true, message: "not active", pending: true},
		{name: "canceled before completion", failure: "cancel completed", wantErr: context.Canceled, pending: true},
		{name: "two successful recoveries"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			source, cache := filepath.Join(root, "source"), filepath.Join(root, "cache")
			require.NoError(t, os.Mkdir(source, 0700))
			restore := recoveryDownloadFixture(source, cache, recoverySnapshot)
			restore.NodeNameList = []string{"cp-a", "cp-b"}
			restore.NodeIPList = []string{"192.0.2.41", "192.0.2.42"}
			restore.ManifestsYaml = filepath.Join(root, "manifests")
			restore.EtcdDataDir = filepath.Join(root, "etcd")
			require.NoError(t, os.Mkdir(restore.ManifestsYaml, 0700))
			for _, name := range []string{"etcd", "kube-apiserver", "kube-controller-manager", "kube-scheduler", "custom"} {
				require.NoError(t, os.WriteFile(filepath.Join(restore.ManifestsYaml, name+".yaml"), []byte(name), 0600))
			}
			manifestFile := filepath.Join(restore.ManifestsYaml, "custom.yaml")
			manifestInfo, err := os.Stat(restore.ManifestsYaml)
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(filepath.Join(restore.EtcdDataDir, "member", "wal"), 0700))
			require.NoError(t, os.MkdirAll(filepath.Join(restore.EtcdDataDir, "member", "snap"), 0700))
			oldDB := writeRecoveryDownloadFixture(t, filepath.Join(restore.EtcdDataDir, recoveryDB), "live DB")
			other := filepath.Join(root, "sentinel")
			otherInfo := writeRecoveryDownloadFixture(t, other, "unrelated")
			sourceFile := filepath.Join(source, recoveryTestKey)
			switch tc.failure {
			case "missing":
			case "directory":
				require.NoError(t, os.Mkdir(sourceFile, 0700))
			case "short":
				writeRecoveryDownloadFixture(t, sourceFile, "short")
			case "checksum":
				writeRecoveryDownloadFixture(t, sourceFile, strings.Repeat("x", len(recoverySnapshot)))
			default:
				writeRecoveryDownloadFixture(t, sourceFile, recoverySnapshot)
			}
			marker := filepath.Join(root, recoveryPending)
			deadline, release := context.WithTimeout(t.Context(), 15*time.Second)
			defer release()
			ctx, cancel := context.WithCancel(deadline)
			defer cancel()
			switch tc.failure {
			case "pre-canceled":
				cancel()
			case "overlap":
				restore.RestoreDir = filepath.Join(restore.EtcdDataDir, "cache")
			case "source overlap":
				restore.BackupPointRootDir = restore.EtcdDataDir
			}
			calls := []string{}
			callCount := map[string]int{}
			poll := func(_ context.Context, check func() (bool, error)) error {
				_, err := check()
				return err
			}
			if tc.retry {
				poll = pollRecovery
			}
			var notHealthy, certificateErr error
			if tc.failure == "startup" || tc.failure == "cancel health" {
				notHealthy = exec.CommandContext(ctx, "/bin/sh", "-c", "exit 1").Run()
				var exit *exec.ExitError
				require.ErrorAs(t, notHealthy, &exit)
				notHealthy = fmt.Errorf("etcd not ready: %w", notHealthy)
			}
			var staging, savedEtcd string
			var healthArgs []string
			host := recoveryHost{
				lookup: func(name string) (string, error) { return name, nil },
				member: func() (string, string, error) { return "cp-a", "192.0.2.41", nil },
				poll:   poll,
				run: func(_ context.Context, name string, args ...string) (string, error) {
					calls = append(calls, name)
					callCount[name]++
					if name == tc.once {
						require.Equal(t, 1, callCount[name], "unexpected retry of %s", name)
					}
					switch name {
					case "etcdutl":
						staging = args[len(args)-1]
						savedEtcd = filepath.Join(filepath.Dir(staging), "original")
						require.Equal(t, []string{"snapshot", "restore", filepath.Join(cache, recoveryTestKey),
							"--name", "cp-a", "--initial-cluster", "cp-a=https://192.0.2.41:2380,cp-b=https://192.0.2.42:2380",
							"--initial-cluster-token", "etcd-cluster", "--initial-advertise-peer-urls", "https://192.0.2.41:2380",
							"--data-dir", staging}, args)
						require.NoError(t, sameRecoveryDirectory(restore.ManifestsYaml, manifestInfo))
						if tc.failure == "" {
							err := restore.runRecovery(ctx, component.Options{}, hostForLock(t))
							require.Error(t, err)
							require.Contains(t, err.Error(), "lock recovery directory")
						}
						if tc.failure == "restore command" {
							return "", commandFailure
						}
						if tc.failure != "no output" {
							require.NoError(t, os.MkdirAll(filepath.Join(staging, "member", "wal"), 0700))
							require.NoError(t, os.MkdirAll(filepath.Join(staging, "member", "snap"), 0700))
							writeRecoveryDownloadFixture(t, filepath.Join(staging, recoveryDB), "restored DB")
						}
						if tc.failure == "cancel before" {
							cancel()
						}
						return "", nil
					case "crictl":
						require.FileExists(t, marker)
						_, err := os.Lstat(restore.ManifestsYaml)
						require.ErrorIs(t, err, os.ErrNotExist)
						require.FileExists(t, filepath.Join(restore.EtcdDataDir, recoveryDB))
						require.Equal(t, []string{
							"--runtime-endpoint", "unix:///run/containerd/containerd.sock",
							"ps", "-a", "--name", "^(etcd|kube-apiserver|kube-controller-manager|kube-scheduler)$", "-o", "json",
						}, args)
						if tc.failure == "startup" && callCount[name] == 1 {
							return `{"containers":[{"metadata":{"name":"etcd"},"labels":{"io.kubernetes.pod.namespace":"kube-system"},"state":"CONTAINER_RUNNING"}]}`, nil
						}
						switch tc.failure {
						case "cri command":
							return `{"containers":[]}`, commandFailure
						case "cri malformed":
							return "{", nil
						case "cri null":
							return `{"containers":null}`, nil
						case "running":
							return `{"containers":[{"metadata":{"name":"etcd"},"labels":{"io.kubernetes.pod.namespace":"kube-system","io.kubernetes.pod.name":"etcd-cp-a"},"state":"CONTAINER_RUNNING"}]}`, nil
						case "cancel stop":
							cancel()
							return "", ctx.Err()
						case "save conflict":
							require.NoError(t, os.Mkdir(savedEtcd, 0700))
							writeRecoveryDownloadFixture(t, filepath.Join(savedEtcd, "foreign"), "do not overwrite")
						case "publish conflict":
							// Occupy the manifest destination after it is hidden. Whole-directory
							// publication must fail without removing the unrelated occupant.
							require.NoError(t, os.Mkdir(restore.ManifestsYaml, 0700))
							writeRecoveryDownloadFixture(t, manifestFile, "do not overwrite")
						}
						return `{"containers":[{"metadata":{"name":"etcd"},"labels":{"io.kubernetes.pod.namespace":"kube-system"},"state":"CONTAINER_EXITED"}]}`, nil
					case "etcdctl":
						require.NoError(t, sameRecoveryDirectory(restore.ManifestsYaml, manifestInfo))
						healthArgs = args
						switch tc.failure {
						case "startup":
							require.LessOrEqual(t, callCount[name], 2)
							if callCount[name] == 1 {
								return "only one endpoint ready", notHealthy
							}
							return "both endpoints ready", nil
						case "cancel health":
							cancel()
							return "", notHealthy
						case "get health":
							return healthyEtcd, commandFailure
						case "health certificate":
							err := exec.CommandContext(ctx, "/bin/sh", "-c", "exit 128").Run()
							var exit *exec.ExitError
							require.ErrorAs(t, err, &exit)
							require.Equal(t, 128, exit.ExitCode())
							certificateErr = fmt.Errorf("open recovery TLS certificate: %w", err)
							return "", certificateErr
						}
						return healthyEtcd, nil
					case "systemctl":
						require.Equal(t, []string{"is-active", "kubelet"}, args)
						switch tc.failure {
						case "cancel completed":
							cancel()
						case "kubelet exit":
							return "active", commandFailure
						case "kubelet inactive":
							return "inactive", nil
						}
						return "active\n", nil
					}
					t.Fatalf("unexpected command %s", name)
					return "", nil
				},
			}
			err = restore.runRecovery(ctx, component.Options{DryRun: tc.failure == "dry run"}, host)
			assertRecoveryDownloadPreserved(t, other, "unrelated", otherInfo)
			if tc.failure == "health certificate" {
				require.Error(t, certificateErr)
				require.ErrorIs(t, err, certificateErr)
			}
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			if tc.message != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.message)
			}
			if tc.pending {
				require.Error(t, err)
				require.Contains(t, err.Error(), marker)
				markerContents, err := os.ReadFile(marker)
				require.NoError(t, err)
				require.Contains(t, string(markerContents), savedEtcd)
				paths := map[string]string{}
				for _, line := range strings.Split(string(markerContents), "\n") {
					key, value, ok := strings.Cut(line, "=")
					if ok {
						paths[key] = value
					}
				}
				originalDB := filepath.Join(restore.EtcdDataDir, recoveryDB)
				if tc.failure == "publish conflict" || strings.Contains(strings.Join(calls, ","), "etcdctl") {
					originalDB = filepath.Join(savedEtcd, recoveryDB)
				}
				assertRecoveryDownloadPreserved(t, originalDB, "live DB", oldDB)
				savedManifestInfo, statErr := os.Lstat(paths["saved_manifests"])
				if errors.Is(statErr, os.ErrNotExist) {
					require.NoError(t, sameRecoveryDirectory(restore.ManifestsYaml, manifestInfo))
				} else {
					require.NoError(t, statErr)
					require.True(t, os.SameFile(savedManifestInfo, manifestInfo))
				}
				if tc.failure == "publish conflict" {
					content, err := os.ReadFile(manifestFile)
					require.NoError(t, err)
					require.Equal(t, "do not overwrite", string(content))
				}
				before := len(calls)
				err = restore.runRecovery(t.Context(), component.Options{}, host)
				require.Error(t, err)
				require.Contains(t, err.Error(), "unresolved recovery")
				require.Len(t, calls, before)
				return
			}
			require.NoFileExists(t, marker)
			require.NoError(t, sameRecoveryDirectory(restore.ManifestsYaml, manifestInfo))
			if tc.failure == "startup" {
				require.NoError(t, err)
				require.Equal(t, []string{"etcdutl", "crictl", "crictl", "etcdctl", "etcdctl", "systemctl"}, calls)
				pki := filepath.Join(root, "pki", "etcd")
				require.Equal(t, []string{"--endpoints=https://192.0.2.41:2379,https://192.0.2.42:2379",
					"--cacert=" + filepath.Join(pki, "ca.crt"), "--cert=" + filepath.Join(pki, "server.crt"),
					"--key=" + filepath.Join(pki, "server.key"), "endpoint", "health"}, healthArgs)
				assertRecoveryDownloadPreserved(t, filepath.Join(savedEtcd, recoveryDB), "live DB", oldDB)
				return
			}
			if tc.failure != "" {
				assertRecoveryDownloadPreserved(t, filepath.Join(restore.EtcdDataDir, recoveryDB), "live DB", oldDB)
				require.NotContains(t, calls, "crictl")
				left, err := filepath.Glob(filepath.Join(root, ".kc-recovery-*"))
				require.NoError(t, err)
				require.Empty(t, left)
				return
			}
			require.NoError(t, err)
			wantCalls := []string{"etcdutl", "crictl", "etcdctl", "systemctl"}
			require.Equal(t, wantCalls, calls)
			assertRecoveryDownloadPreserved(t, filepath.Join(savedEtcd, recoveryDB), "live DB", oldDB)
			firstSaved := savedEtcd
			firstRestored, err := os.Stat(filepath.Join(restore.EtcdDataDir, recoveryDB))
			require.NoError(t, err)
			require.NoError(t, restore.runRecovery(ctx, component.Options{}, host))
			require.Equal(t, append(wantCalls, wantCalls...), calls)
			require.NotEqual(t, firstSaved, savedEtcd)
			assertRecoveryDownloadPreserved(t, filepath.Join(firstSaved, recoveryDB), "live DB", oldDB)
			assertRecoveryDownloadPreserved(t, filepath.Join(savedEtcd, recoveryDB), "restored DB", firstRestored)
			require.NoError(t, sameRecoveryDirectory(restore.ManifestsYaml, manifestInfo))
			require.NoFileExists(t, marker)
		})
	}
}

func TestRecoveryInstanceIsIndependent(t *testing.T) {
	template := &Recovery{RestoreDir: "/first"}
	first := template.NewInstance().(*Recovery)
	second := template.NewInstance().(*Recovery)
	require.Empty(t, first.RestoreDir)
	first.RestoreDir = "/changed"
	require.Empty(t, second.RestoreDir)
	require.Equal(t, "/first", template.RestoreDir)
}

func hostForLock(t *testing.T) recoveryHost {
	return recoveryHost{
		member: func() (string, string, error) {
			t.Fatal("concurrent recovery proceeded past the lock")
			return "", "", nil
		},
	}
}

func TestRecoveryMoveDoesNotReplaceDestination(t *testing.T) {
	root := t.TempDir()
	source, target := filepath.Join(root, "source"), filepath.Join(root, "target")
	require.NoError(t, os.Mkdir(source, 0700))
	require.NoError(t, os.Mkdir(target, 0700))
	sentinel := filepath.Join(target, "sentinel")
	original := writeRecoveryDownloadFixture(t, sentinel, "unrelated")
	info, err := os.Stat(source)
	require.NoError(t, err)

	moved, err := moveRecoveryDirectory(t.Context(), source, target, info)
	require.ErrorIs(t, err, os.ErrExist)
	require.False(t, moved)
	require.NoError(t, sameRecoveryDirectory(source, info))
	assertRecoveryDownloadPreserved(t, sentinel, "unrelated", original)
}
