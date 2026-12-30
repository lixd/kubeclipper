package clusteroperation

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	"github.com/kubeclipper/kubeclipper/pkg/operationv2"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1/k8s"
	operations "github.com/kubeclipper/kubeclipper/pkg/scheme/operations/v1alpha1"
)

func TestTopologyDrainUsesRegisteredName(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:6443")
	require.NoError(t, err)
	defer listener.Close()

	for _, tc := range []struct {
		name   string
		role   common.NodeRole
		remove bool
		etcd   bool
	}{
		{name: "remove worker", role: common.NodeRoleWorker, remove: true},
		{name: "remove master", role: common.NodeRoleMaster, remove: true, etcd: true},
		{name: "promote", role: common.NodeRoleMaster},
		{name: "demote", role: common.NodeRoleWorker, etcd: true},
	} {
		for _, ipAsName := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ipAsName=%t", tc.name, ipAsName), func(t *testing.T) {
				clu := &v1.Cluster{
					ObjectMeta:        metav1.ObjectMeta{Name: "demo", UID: "cluster-uid"},
					KubernetesVersion: "v1.37.0",
					ContainerRuntime:  v1.ContainerRuntime{Type: v1.CRIContainerd},
					Networking:        v1.Networking{IPFamily: v1.IPFamilyIPv4, DNSDomain: "cluster.local"},
					Kubelet:           v1.Kubelet{IPAsName: ipAsName, NodeIP: "192.0.2.99"},
				}
				executor := component.Node{ID: "surviving-agent", IPv4: "127.0.0.1", NodeIPv4: "192.0.2.10", Hostname: "surviving-host"}
				target := component.Node{ID: "target-agent", IPv4: "127.0.0.2", NodeIPv4: "192.0.2.20", Hostname: "target-host"}
				extra := &component.ExtraMetadata{KubeVersion: clu.KubernetesVersion, OperationID: "topology", Masters: component.NodeList{executor}}
				refs := v1.WorkerNodeList{{ID: target.ID}}
				selected := []component.Node{target}
				pending := v1.PendingOperation{OperationType: v1.OperationRemoveNodes}
				if tc.remove {
					pending.ExtraData, err = json.Marshal(PatchNodes{Operation: NodesOperationRemove, Role: tc.role, Nodes: refs, ConvertNodes: selected})
				} else {
					pending.OperationType = v1.OperationConvertNodes
					pending.ExtraData, err = json.Marshal(PatchConvertNodes{Role: tc.role, Nodes: refs, ConvertNodes: selected})
				}
				require.NoError(t, err)
				plan, err := BuildOperationAdapter(clu, pending, extra, nil, nil)
				require.NoError(t, err)
				drain := plan.Steps[0]
				require.Equal(t, "drainNode", drain.Name)
				require.False(t, drain.ErrIgnore)
				require.Equal(t, []v1.StepNode{{ID: "surviving-agent", IPv4: "127.0.0.1", NodeIPv4: "192.0.2.10", Hostname: "surviving-host"}}, drain.Nodes)
				var payload k8s.Drain
				require.NoError(t, json.Unmarshal(drain.Commands[0].CustomCommand, &payload))
				name := "target-host"
				if ipAsName {
					name = "192.0.2.20"
				}
				require.Equal(t, name, payload.Hostname)
				require.Equal(t, []string{"--ignore-daemonsets", "--delete-emptydir-data", "--force", "--timeout=5m"}, payload.ExtraArgs)

				indices := map[string]int{}
				for i, step := range plan.Steps {
					indices[step.Name] = i
				}
				if tc.etcd {
					remove := plan.Steps[1]
					require.Equal(t, "removeEtcdMember", remove.Name)
					require.Equal(t, drain.Nodes, remove.Nodes)
					var member k8s.EtcdMemberRemove
					require.NoError(t, json.Unmarshal(remove.Commands[0].CustomCommand, &member))
					require.Equal(t, []string{"127.0.0.2", "192.0.2.20"}, member.MemberIPs)
					require.Equal(t, []string{"127.0.0.1", "192.0.2.10"}, member.LocalIPs)
					require.Equal(t, "kubeadmReset", plan.Steps[2].Name)
				} else {
					require.NotContains(t, indices, "removeEtcdMember")
				}
				if tc.remove {
					require.Greater(t, indices["kubeadmReset"], 0)
					require.NotContains(t, indices, "joinNode")
				} else {
					join, ready := indices["joinNode"], indices["waitForAddedNodesReady"]
					require.Greater(t, join, 0)
					require.Greater(t, ready, join)
					if tc.etcd {
						require.Greater(t, join, indices["kubeadmReset"])
					}
					step := plan.Steps[ready]
					require.Equal(t, drain.Nodes, step.Nodes)
					var check k8s.AddedNodesReady
					require.NoError(t, json.Unmarshal(step.Commands[0].CustomCommand, &check))
					require.Equal(t, []string{name}, check.NodeNames)
				}

				op, err := operationv2.FromCoreOperation(context.Background(), plan, clu, drainPlanNodes{})
				require.NoError(t, err)
				require.Equal(t, []operations.NodeReference{{Name: "surviving-agent", UID: "surviving-uid", IP: "127.0.0.1"}}, op.Spec.Steps[0].Targets)
			})
		}
	}
}

type drainPlanNodes struct{}

func (drainPlanNodes) GetNodeEx(_ context.Context, id, _ string) (*v1.Node, error) {
	n := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: id}}
	switch id {
	case "surviving-agent":
		n.UID, n.Status.Ipv4DefaultIP = "surviving-uid", "127.0.0.1"
	case "target-agent":
		n.UID, n.Status.Ipv4DefaultIP = "target-uid", "127.0.0.2"
	default:
		return nil, fmt.Errorf("unexpected agent %q", id)
	}
	return n, nil
}
