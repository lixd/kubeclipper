package k8s

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
)

func TestWorkerAPIJoinAddresses(t *testing.T) {
	const vip = "169.254.169.100"
	for _, tc := range []struct {
		name, vip, firstIP, secondIP, badMaster string
		multiple, provider                      bool
	}{
		{name: "split networks", vip: vip, firstIP: "192.0.2.11", secondIP: "192.0.2.12", multiple: true},
		{name: "same network", vip: vip, firstIP: "10.0.0.11", secondIP: "10.0.0.12", multiple: true},
		{name: "duplicate VIP backends", vip: vip, firstIP: "192.0.2.11", secondIP: "192.0.2.11", multiple: true, badMaster: "cp-b"},
		{name: "direct without VIP", firstIP: "192.0.2.11"},
		{name: "single missing without VIP", badMaster: "cp-a"},
		{name: "missing VIP backend", vip: vip, firstIP: "192.0.2.11", multiple: true, badMaster: "cp-b"},
		{name: "non IPv4 VIP backend", vip: vip, firstIP: "192.0.2.11", secondIP: "2001:db8::12", multiple: true, badMaster: "cp-b"},
		{name: "multiple without VIP", firstIP: "192.0.2.11", multiple: true},
		{name: "provider uses only its first master without VIP", firstIP: "192.0.2.11", multiple: true, provider: true},
		{name: "provider requires its first master without VIP", secondIP: "192.0.2.12", multiple: true, provider: true, badMaster: "cp-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &v1.Cluster{Networking: v1.Networking{WorkerNodeVip: tc.vip}}
			extra := &component.ExtraMetadata{Masters: component.NodeList{
				{ID: "cp-a", IPv4: "10.0.0.11", NodeIPv4: tc.firstIP},
			}}
			if tc.multiple {
				extra.Masters = append(extra.Masters, component.Node{ID: "cp-b", IPv4: "10.0.0.12", NodeIPv4: tc.secondIP})
			}
			if tc.provider {
				c.Labels = map[string]string{common.LabelClusterProviderName: "external"}
			}
			target := v1.StepNode{ID: "worker", IPv4: "10.0.0.21", NodeIPv4: "192.0.2.21"}
			steps, err := (&ClusterNode{}).InitStepper(c, extra).InstallSteps(NodeRoleWorker, []v1.StepNode{target})
			if tc.badMaster != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.badMaster)
				require.Empty(t, steps)
				return
			}
			require.NoError(t, err)
			require.Len(t, steps, 1)
			require.Equal(t, []v1.StepNode{target}, steps[0].Nodes)
			var join ClusterNode
			require.NoError(t, json.Unmarshal(steps[0].Commands[0].CustomCommand, &join))
			require.Equal(t, tc.firstIP, join.JoinMasterIP)
			require.Equal(t, tc.vip, join.WorkerNodeVIP)
			if tc.provider {
				conf := (&KubeadmConfig{}).InitStepper(c, extra)
				require.Equal(t, tc.firstIP+":6443", conf.ControlPlaneEndpoint)
			}
			if tc.multiple && tc.vip != "" {
				require.Equal(t, map[string]string{"cp-a": tc.firstIP, "cp-b": tc.secondIP}, join.Masters)
				var pod bytes.Buffer
				require.NoError(t, join.renderIPVSCarePod(&pod))
				for _, endpoint := range []string{tc.vip, tc.firstIP, tc.secondIP} {
					require.Contains(t, pod.String(), endpoint+":6443")
				}
			}
		})
	}
}

func TestWorkerAPIRefreshAddresses(t *testing.T) {
	c := &v1.Cluster{Networking: v1.Networking{WorkerNodeVip: "169.254.169.100"}}
	extra := &component.ExtraMetadata{Masters: component.NodeList{
		{ID: "cp-leaving", IPv4: "10.0.0.13"},
		{ID: "cp-original", IPv4: "10.0.0.11", NodeIPv4: "192.0.2.11"},
		{ID: "cp-joining", IPv4: "10.0.0.12", NodeIPv4: "192.0.2.12"},
	}}
	workers := []v1.StepNode{{ID: "worker", IPv4: "10.0.0.21"}}
	for _, tc := range []struct {
		name, duplicateID, problem string
		leaving                    []v1.StepNode
		want                       map[string]string
	}{
		{name: "reject missing retained backend", problem: "cp-leaving"},
		{name: "keep joining backend", leaving: []v1.StepNode{{ID: "cp-leaving"}}, want: map[string]string{"cp-original": "192.0.2.11", "cp-joining": "192.0.2.12"}},
		{name: "return to direct", leaving: []v1.StepNode{{ID: "cp-leaving"}, {ID: "cp-original"}}, want: map[string]string{"cp-joining": "192.0.2.12"}},
		{name: "reject duplicate retained backends", duplicateID: "cp-joining", leaving: []v1.StepNode{{ID: "cp-leaving"}}, problem: "192.0.2.11"},
		{name: "drop competing backend before validation", duplicateID: "cp-leaving", leaving: []v1.StepNode{{ID: "cp-leaving"}}, want: map[string]string{"cp-original": "192.0.2.11", "cp-joining": "192.0.2.12"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadata := *extra
			metadata.Masters = append(component.NodeList(nil), extra.Masters...)
			for i, master := range metadata.Masters {
				if master.ID == tc.duplicateID {
					metadata.Masters[i].NodeIPv4 = "192.0.2.11"
				}
			}
			steps, err := LvsCareRefreshSteps(c, &metadata, workers, tc.leaving)
			if tc.problem != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.problem)
				require.Empty(t, steps)
				return
			}
			require.NoError(t, err)
			require.Len(t, steps, 1)
			require.Equal(t, workers, steps[0].Nodes)
			var refresh LvsCare
			require.NoError(t, json.Unmarshal(steps[0].Commands[0].CustomCommand, &refresh))
			require.Equal(t, tc.want, refresh.Masters)
			require.Equal(t, c.Networking.WorkerNodeVip, refresh.WorkerNodeVIP)
			require.Equal(t, "apiserver.cluster.local", refresh.APIServerDomainName)
		})
	}
}
