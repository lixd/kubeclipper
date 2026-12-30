package k8s

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	delivery "github.com/kubeclipper/kubeclipper/pkg/delivery/apis"
	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
)

func TestInstallMetadataUsesRegisteredNames(t *testing.T) {
	for _, cni := range []string{"without-cni", "with-cni"} {
		for _, naming := range []string{"hostname", "node-ip"} {
			t.Run(cni+"/"+naming, func(t *testing.T) {
				cluster, meta := installMetadataFixture()
				meta.OnlyInstallKubernetesComp = cni == "without-cni"
				cluster.Kubelet.IPAsName = naming == "node-ip"
				steps, err := installMetadataPlan(t, cluster, meta)
				require.NoError(t, err)

				index := func(name string) int {
					return slices.IndexFunc(steps, func(s v1.Step) bool { return s.Name == name })
				}
				update := index("updateNodeMetadata")
				require.Greater(t, update, 0)
				require.Greater(t, index("joinNode"), -1)
				for i, step := range steps {
					switch step.Name {
					case "joinNode":
						require.Less(t, i, update)
					case "updateNodeMetadata":
						require.Equal(t, update, i, "metadata step must be unique")
					}
				}
				require.Greater(t, index("registerServiceAccount"), update)
				if meta.OnlyInstallKubernetesComp {
					require.Equal(t, -1, index("calico-chartLoad"))
				} else {
					require.Greater(t, index("calico-chartLoad"), 0)
					require.Greater(t, update, index("calico-chartLoad"))
				}

				master, second, worker := "cp-one", "cp-two", "worker-three"
				if cluster.Kubelet.IPAsName {
					master, second, worker = "192.0.2.41", "192.0.2.42", "192.0.2.43"
				}
				step := steps[update]
				require.True(t, step.ErrIgnore)
				require.Len(t, step.Nodes, 1)
				require.Equal(t, v1.StepNode{ID: "kc-b", IPv4: "10.0.0.2", NodeIPv4: "192.0.2.42", Hostname: "cp-two"}, step.Nodes[0])
				want := []string{
					"kubectl taint node " + master + " node-role.kubernetes.io/master- || true",
					"kubectl taint node " + master + " node-role.kubernetes.io/control-plane- || true",
					"kubectl label node " + master + " group=first",
					"kubectl taint node " + second + " dedicated=true:NoSchedule || true",
					"kubectl label node " + worker + " pool=blue",
				}
				require.Len(t, step.Commands, len(want))
				for i, command := range step.Commands {
					require.Equal(t, []string{"/bin/bash", "-c", want[i]}, command.ShellCommand)
				}
				_, original := installMetadataFixture()
				require.Equal(t, original.Masters, meta.Masters)
				require.Equal(t, original.Workers, meta.Workers)
			})
		}
	}
}

func TestInstallMetadataTargetMissingFromSnapshot(t *testing.T) {
	cluster, meta := installMetadataFixture()
	cluster.Kubelet.IPAsName = true
	meta.OnlyInstallKubernetesComp = true
	cluster.Workers[0].ID = "missing-worker"
	steps, err := installMetadataPlan(t, cluster, meta)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing-worker")
	require.Empty(t, steps)
}

func installMetadataFixture() (v1.Cluster, component.ExtraMetadata) {
	cluster := v1.Cluster{
		KubernetesVersion: "v1.36.4",
		ContainerRuntime:  v1.ContainerRuntime{Type: v1.CRIContainerd},
		Kubelet:           v1.Kubelet{NodeIP: "192.0.2.99"},
		CNI:               v1.CNI{Type: "calico", Version: "v3.30.2"},
		Networking:        v1.Networking{IPFamily: v1.IPFamilyIPv4, Pods: v1.NetworkRanges{CIDRBlocks: []string{"172.24.0.0/16"}}},
		Masters: v1.WorkerNodeList{
			{ID: "kc-a", Labels: map[string]string{"group": "first"}},
			{ID: "kc-b", Taints: []v1.Taint{{Key: "dedicated", Value: "true", Effect: v1.TaintEffectNoSchedule}}},
		},
		Workers: v1.WorkerNodeList{
			{ID: "kc-c", Labels: map[string]string{"pool": "blue"}, Taints: []v1.Taint{{Key: "worker-only", Effect: v1.TaintEffectNoSchedule}}},
			{ID: "kc-d"},
		},
	}
	cluster.Name = "test"
	return cluster, component.ExtraMetadata{
		ClusterName: cluster.Name, KubeVersion: cluster.KubernetesVersion,
		Masters: component.NodeList{
			{ID: "kc-b", IPv4: "10.0.0.2", NodeIPv4: "192.0.2.42", Hostname: "cp-two"},
			{ID: "kc-a", IPv4: "10.0.0.1", NodeIPv4: "192.0.2.41", Hostname: "cp-one"},
		},
		Workers: component.NodeList{
			{ID: "kc-d", IPv4: "10.0.0.4", Hostname: "worker-four"},
			{ID: "kc-c", IPv4: "10.0.0.3", NodeIPv4: "192.0.2.43", Hostname: "worker-three"},
		},
	}
}

func installMetadataPlan(t *testing.T, cluster v1.Cluster, metadata component.ExtraMetadata) ([]v1.Step, error) {
	t.Helper()
	plan := &delivery.ResolvedArtifactPlan{Components: []delivery.ResolvedComponent{
		{Kind: "k8s", Name: "k8s", Version: cluster.KubernetesVersion},
		{Kind: "k8s-extension", Name: "k8s-extension", Version: "v1"},
	}}
	ctx := component.WithResolvedArtifactPlan(t.Context(), plan)
	runnable := Runnable(cluster)
	return runnable.makeInstallSteps(ctx, &metadata)
}
