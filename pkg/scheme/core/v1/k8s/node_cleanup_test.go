package k8s

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
)

func TestNodeRemovalCleansOnlyLeavingNodeCNIState(t *testing.T) {
	listener := availableMasterListener(t)
	defer func() { _ = (*listener).Close() }()
	for _, role := range []string{NodeRoleMaster, NodeRoleWorker} {
		t.Run(role, func(t *testing.T) {
			metadata := masterStepFixtureMetadata()
			cluster := masterStepFixtureCluster()
			leaving := v1.StepNode{ID: "joining", IPv4: "127.0.0.1", NodeIPv4: "127.0.0.1", Hostname: "joining"}
			if role == NodeRoleWorker {
				leaving = v1.StepNode{ID: "worker-1", IPv4: "192.0.2.10", NodeIPv4: "192.0.2.10", Hostname: "worker-1"}
			}
			generator := (&GenNode{}).InitStepper(metadata, cluster, role)
			if err := generator.MakeUninstallSteps(metadata, []v1.StepNode{leaving}); err != nil {
				t.Fatal(err)
			}
			steps := generator.GetSteps(v1.ActionUninstall)
			for name, paths := range map[string][]string{"cleanCNIConfig": {CniDefaultConfigDir}, "removeCNIData": {"/var/lib/cni", "/var/lib/calico"}} {
				step := findStep(t, steps, name)
				if len(step.Nodes) != 1 || step.Nodes[0].ID != leaving.ID {
					t.Fatalf("%s targets surviving nodes: %v", name, step.Nodes)
				}
				if step.ErrIgnore {
					t.Fatalf("%s must expose a cleanup failure before node reuse", name)
				}
				expected := append([]string{"rm", "-rf"}, paths...)
				if len(step.Commands) != 1 || !reflect.DeepEqual(step.Commands[0].ShellCommand, expected) {
					t.Fatalf("%s must remove stale CNI configuration and identity state", name)
				}
			}
		})
	}
}

func TestClusterAndNodeCleanupNeverRecursivelyRemoveMountedCalicoRuntime(t *testing.T) {
	listener := availableMasterListener(t)
	defer func() { _ = (*listener).Close() }()
	metadata := masterStepFixtureMetadata()
	cluster := masterStepFixtureCluster()
	node := (&GenNode{}).InitStepper(metadata, cluster, NodeRoleWorker)
	if err := node.MakeUninstallSteps(metadata, []v1.StepNode{{ID: "worker-1", IPv4: "192.0.2.10", Hostname: "worker-1"}}); err != nil {
		t.Fatal(err)
	}
	runnable := Runnable(*cluster)
	full, err := runnable.makeUninstallSteps(metadata)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range append(node.GetSteps(v1.ActionUninstall), full...) {
		for _, cmd := range step.Commands {
			for _, arg := range cmd.ShellCommand {
				if arg == "/var/run/calico" {
					t.Fatalf("%s recursively removes a runtime directory containing host cgroup mounts", step.Name)
				}
			}
		}
	}
}

func TestClusterDeletionLeavesKubeletRootCleanupToPackage(t *testing.T) {
	for _, topology := range []string{"single control plane", "control planes and worker"} {
		for _, root := range []struct{ name, configured, want string }{
			{name: "default root", want: KubeletDefaultDataDir},
			{name: "custom root", configured: "/srv/kc/kubelet", want: "/srv/kc/kubelet"},
		} {
			t.Run(topology+"/"+root.name, func(t *testing.T) {
				cluster := masterStepFixtureCluster()
				metadata := masterStepFixtureMetadata()
				worker := topology == "control planes and worker"
				all := []string{"joining", "surviving", "worker-1"}
				if worker {
					cluster.Workers = v1.WorkerNodeList{{ID: "worker-1"}}
				} else {
					metadata.Masters = metadata.Masters[:1]
					metadata.Workers = nil
					all = all[:1]
				}
				cluster.Kubelet.RootDir = root.configured
				cluster.Complete() // The delete handler completes defaults before planning.
				runnable := Runnable(*cluster)
				steps, err := runnable.makeUninstallSteps(metadata)
				require.NoError(t, err)

				assert.Equal(t, []string{"cleanStorage", "kubeadmReset", "cleanContainer", "cleanCNIConfig", "removeCNIData",
					"unInstallPackages", "unInstallExtension", "cleanCalicoNetwork", "removeKubeConfig", "clearIPVS",
					"removeDummyInterface", "removeHostname"}, stepNames(steps))

				for _, name := range []string{"kubeadmReset", "cleanContainer", "cleanCNIConfig", "removeCNIData", "unInstallPackages", "removeHostname"} {
					step := findStep(t, steps, name)
					var ids []string
					for _, node := range step.Nodes {
						ids = append(ids, node.ID)
					}
					assert.Equal(t, all, ids, name)
					assert.Equal(t, name != "kubeadmReset" && name != "unInstallPackages", step.ErrIgnore, name)
				}
				for name, paths := range map[string][]string{"cleanCNIConfig": {CniDefaultConfigDir}, "removeCNIData": {"/var/lib/cni", "/var/lib/calico"}} {
					step := findStep(t, steps, name)
					require.Len(t, step.Commands, 1)
					assert.Equal(t, append([]string{"rm", "-rf"}, paths...), step.Commands[0].ShellCommand)
				}

				reset := findStep(t, steps, "kubeadmReset")
				assert.Equal(t, 3*time.Minute, reset.Timeout.Duration)
				assert.Equal(t, int32(1), reset.RetryTimes)
				require.Len(t, reset.Commands, 1)
				assert.Equal(t, []string{"bash", "-c", "if command -v kubeadm >/dev/null 2>&1; then kubeadm reset -f --cleanup-tmp-dir; fi"}, reset.Commands[0].ShellCommand)
				pack := findStep(t, steps, "unInstallPackages")
				assert.Equal(t, v1.ActionUninstall, pack.Action)
				assert.Equal(t, 10*time.Minute, pack.Timeout.Duration)
				assert.Equal(t, int32(1), pack.RetryTimes)
				require.Len(t, pack.Commands, 1)
				assert.Equal(t, v1.CommandCustom, pack.Commands[0].Type)
				var payload Package
				require.NoError(t, json.Unmarshal(pack.Commands[0].CustomCommand, &payload))
				assert.Equal(t, root.want, payload.KubeletDir)
				assert.Contains(t, NodeInstallDirectories(cluster, true).Kubelet, root.want)
			})
		}
	}
}

func TestClusterDeletionResetPreservesNativeFailure(t *testing.T) {
	runnable := Runnable(*masterStepFixtureCluster())
	steps, err := runnable.makeUninstallSteps(masterStepFixtureMetadata())
	require.NoError(t, err)
	reset := findStep(t, steps, "kubeadmReset")

	dir := t.TempDir()
	run := func() ([]byte, error) {
		cmd := exec.CommandContext(t.Context(), "/bin/bash", "-c", reset.Commands[0].ShellCommand[2])
		cmd.Env = []string{"PATH=" + dir}
		return cmd.CombinedOutput()
	}
	output, err := run()
	require.NoError(t, err, "%s", output) // Missing kubeadm remains safe to skip.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kubeadm"), []byte("#!/bin/sh\nprintf '%s\\n' \"$*\"\nexit 42\n"), 0700))
	output, err = run()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, 42, exit.ExitCode())
	assert.Equal(t, "reset -f --cleanup-tmp-dir\n", string(output))
}

func TestNodeInstallResetRunsOncePerAttempt(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "arguments")
	t.Setenv("PATH", dir)
	t.Setenv("RESET_TEST_LOG", log)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bash"), []byte("#!/bin/sh\nexec /bin/bash \"$@\"\n"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kubeadm"), []byte(`#!/bin/sh
printf '%s\n' "$*" >> "$RESET_TEST_LOG"
exit "$RESET_TEST_CODE"
`), 0700))

	t.Setenv("RESET_TEST_CODE", "42")
	require.NoError(t, resetKubeadm(t.Context(), true))
	_, err := os.Lstat(log)
	require.ErrorIs(t, err, os.ErrNotExist)

	err = resetKubeadm(t.Context(), false)
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 42, exit.ExitCode())
	calls, err := os.ReadFile(log)
	require.NoError(t, err)
	const want = "reset -f --cleanup-tmp-dir\n"
	require.Equal(t, want, string(calls))

	t.Setenv("RESET_TEST_CODE", "0")
	require.NoError(t, resetKubeadm(t.Context(), false))
	calls, err = os.ReadFile(log)
	require.NoError(t, err)
	require.Equal(t, want+want, string(calls))
}

func TestNodeInstallResetIsOwnedByInitAndJoin(t *testing.T) {
	cluster, metadata := installMetadataFixture()
	metadata.OnlyInstallKubernetesComp = true
	steps, err := installMetadataPlan(t, cluster, metadata)
	require.NoError(t, err)
	var started bool
	var roles []string
	for _, step := range steps {
		require.NotEqual(t, "kubeadmReset", step.Name)
		switch step.Name {
		case "initControlPlane":
			require.False(t, started)
			require.Len(t, step.Nodes, 1)
			require.Equal(t, "kc-b", step.Nodes[0].ID)
			started = true
		case "joinNode":
			require.True(t, started)
			require.Len(t, step.Commands, 1)
			var join ClusterNode
			require.NoError(t, json.Unmarshal(step.Commands[0].CustomCommand, &join))
			roles = append(roles, join.NodeRole)
			if join.NodeRole == NodeRoleMaster {
				require.Len(t, step.Nodes, 1)
				require.Equal(t, "kc-a", step.Nodes[0].ID)
			} else {
				require.Len(t, step.Nodes, 2)
				require.Equal(t, "kc-d", step.Nodes[0].ID)
				require.Equal(t, "kc-c", step.Nodes[1].ID)
			}
		}
	}
	require.True(t, started)
	require.Equal(t, []string{NodeRoleMaster, NodeRoleWorker}, roles)
}
