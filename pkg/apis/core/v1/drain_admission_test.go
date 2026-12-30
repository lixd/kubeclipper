package v1

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/emicklei/go-restful"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mock "github.com/kubeclipper/kubeclipper/pkg/models/cluster/mock"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/simple/generic"
)

func TestDrainAdmissionProtectsRetainedMembers(t *testing.T) {
	for _, use := range []struct {
		path    string
		payload string
		convert bool
	}{
		{path: "/nodes", payload: `"operation":"remove","role":"worker"`},
		{path: "/nodes/convert", payload: `"role":"master"`, convert: true},
	} {
		for _, tc := range []struct {
			name, target, master, worker, problem string
			duplicate, batch, defaultMode         bool
			status                                int
		}{
			{name: "same as control plane", target: "192.0.2.10", master: "192.0.2.10", worker: "192.0.2.30", problem: "master-agent", status: 400},
			{name: "same as retained worker", target: "192.0.2.20", master: "192.0.2.10", worker: "192.0.2.20", problem: "worker-agent", status: 400},
			{name: "unknown control plane", target: "192.0.2.20", problem: "master-agent", status: 400},
			{name: "missing target IPv4", master: "192.0.2.10", problem: "target-agent", status: 400},
			{name: "invalid target IPv4", target: "2001:db8::1", master: "192.0.2.10", problem: "target-agent", status: 400},
			{name: "duplicate target", target: "192.0.2.20", master: "192.0.2.10", duplicate: true, problem: "target-agent", status: 400},
			{name: "duplicate target IPv4", target: "192.0.2.20", master: "192.0.2.10", batch: true, problem: "192.0.2.20", status: 400},
			{name: "read failure", target: "192.0.2.20", master: "error", problem: "master-agent", status: 500},
			{name: "missing retained worker IPv4", target: "192.0.2.20", master: "192.0.2.10", problem: "worker-agent", status: 400},
			{name: "invalid retained worker IPv4", target: "192.0.2.20", master: "192.0.2.10", worker: "2001:db8::30", problem: "worker-agent", status: 400},
			{name: "restored distinct retained worker IPv4", target: "192.0.2.20", master: "192.0.2.10", worker: "192.0.2.30", status: 200},
			{name: "hostname mode does not read peers", defaultMode: true, status: 200},
		} {
			for _, query := range []string{"", "?dryRun=true"} {
				t.Run(use.path+"/"+tc.name+query, func(t *testing.T) {
					operator := mock.NewMockOperator(gomock.NewController(t))
					clu := &corev1.Cluster{
						ObjectMeta: metav1.ObjectMeta{Name: "demo", UID: "cluster-uid", ResourceVersion: "1"},
						Masters:    corev1.WorkerNodeList{{ID: "master-agent"}},
						Workers:    corev1.WorkerNodeList{{ID: "target-agent"}, {ID: "worker-agent"}},
						Kubelet:    corev1.Kubelet{IPAsName: !tc.defaultMode, NodeIP: "192.0.2.99"},
					}
					operator.EXPECT().GetClusterEx(gomock.Any(), "demo", "0").Return(clu.DeepCopy(), nil)
					ips := map[string]string{"target-agent": tc.target, "master-agent": tc.master, "worker-agent": tc.worker}
					extra := ""
					if tc.duplicate {
						extra = `,{"id":"target-agent"}`
					}
					if tc.batch {
						extra = `,{"id":"worker-agent"}`
						ips["worker-agent"] = tc.target
					}
					nodeReads := map[string]int{}
					readNode := func(id string) (*corev1.Node, error) {
						ip, ok := ips[id]
						if !ok || ip == "error" {
							return nil, errors.New("node lookup failed")
						}
						return &corev1.Node{
							ObjectMeta: metav1.ObjectMeta{Name: id, UID: "agent-uid"},
							Status:     corev1.NodeStatus{Ipv4DefaultIP: "10.0.0.1", NodeIpv4DefaultIP: ip, NodeInfo: corev1.NodeSystemInfo{Hostname: id + "-host"}},
						}, nil
					}
					operator.EXPECT().GetNodeEx(gomock.Any(), gomock.Any(), "0").DoAndReturn(func(_ context.Context, id, _ string) (*corev1.Node, error) {
						nodeReads[id]++
						return readNode(id)
					}).AnyTimes()
					operator.EXPECT().GetNode(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (*corev1.Node, error) {
						return readNode(id)
					}).AnyTimes()
					nodeWrites, clusterWrites := 0, 0
					operator.EXPECT().UpdateNode(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, node *corev1.Node) (*corev1.Node, error) {
						nodeWrites++
						return node, nil
					}).AnyTimes()
					operator.EXPECT().UpdateCluster(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *corev1.Cluster) (*corev1.Cluster, error) {
						clusterWrites++
						require.Len(t, got.PendingOperations, 1)
						return got, nil
					}).AnyTimes()
					operations := &backupTestOperations{}
					h := &handler{clusterOperator: operator, operationV2Store: operations, genericConfig: &generic.ServerRunOptions{}}
					ws := new(restful.WebService).Path("/").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
					ws.Route(ws.PUT("/clusters/{name}/nodes").To(h.AddOrRemoveNodes))
					ws.Route(ws.PUT("/clusters/{name}/nodes/convert").To(h.ConvertNodes))
					server := restful.NewContainer()
					server.Add(ws)
					body := `{` + use.payload + `,"nodes":[{"id":"target-agent"}` + extra + `]}`
					req := httptest.NewRequest(http.MethodPut, "/clusters/demo"+use.path+query, strings.NewReader(body))
					req.Header.Set("Content-Type", restful.MIME_JSON)
					res := httptest.NewRecorder()
					server.ServeHTTP(res, req)
					require.Equal(t, tc.status, res.Code, res.Body.String())
					if tc.problem != "" {
						require.Contains(t, res.Body.String(), tc.problem)
					}
					if tc.status == 200 && query == "" {
						require.Equal(t, 1, clusterWrites)
						if !use.convert {
							require.Equal(t, 1, nodeWrites)
						}
					} else {
						require.Zero(t, clusterWrites)
						require.Zero(t, nodeWrites)
					}
					require.Zero(t, operations.creates)
					if tc.defaultMode {
						require.Equal(t, map[string]int{"target-agent": 1}, nodeReads)
					} else if tc.status == 200 {
						require.Equal(t, map[string]int{"target-agent": 1, "master-agent": 1, "worker-agent": 1}, nodeReads)
					}
				})
			}
		}
	}
}
