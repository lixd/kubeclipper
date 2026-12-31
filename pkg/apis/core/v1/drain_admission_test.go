package v1

import (
	"context"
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

func TestDrainAdmissionValidatesOnlyTargets(t *testing.T) {
	for _, use := range []struct {
		path    string
		payload string
		convert bool
	}{
		{path: "/nodes", payload: `"operation":"remove","role":"worker"`},
		{path: "/nodes/convert", payload: `"role":"master"`, convert: true},
	} {
		for _, tc := range []struct {
			name, target, problem string
			defaultMode           bool
			status                int
		}{
			{name: "missing target IPv4", problem: "target-agent", status: 400},
			{name: "invalid target IPv4", target: "2001:db8::1", problem: "target-agent", status: 400},
			{name: "node IPv4 without peer reads", target: "192.0.2.20", status: 200},
			{name: "hostname mode without node IPv4", defaultMode: true, status: 200},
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
					node := &corev1.Node{
						ObjectMeta: metav1.ObjectMeta{Name: "target-agent", UID: "agent-uid"},
						Status:     corev1.NodeStatus{Ipv4DefaultIP: "10.0.0.1", NodeIpv4DefaultIP: tc.target, NodeInfo: corev1.NodeSystemInfo{Hostname: "target-host"}},
					}
					operator.EXPECT().GetNodeEx(gomock.Any(), "target-agent", "0").Return(node, nil)
					if tc.status == http.StatusOK && query == "" && !use.convert {
						operator.EXPECT().GetNode(gomock.Any(), "target-agent").Return(node, nil)
					}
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
					body := `{` + use.payload + `,"nodes":[{"id":"target-agent"}]}`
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

				})
			}
		}
	}
}
