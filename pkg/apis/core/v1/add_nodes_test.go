package v1

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/emicklei/go-restful"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	delivery "github.com/kubeclipper/kubeclipper/pkg/delivery/apis"
	mock "github.com/kubeclipper/kubeclipper/pkg/models/cluster/mock"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	agentclient "github.com/kubeclipper/kubeclipper/pkg/simple/client/agent"
	"github.com/kubeclipper/kubeclipper/pkg/simple/generic"
)

func TestAddNodesRejectsUnresolvedUpgrade(t *testing.T) {
	operator := mock.NewMockOperator(gomock.NewController(t))
	cluster := &corev1.Cluster{
		ObjectMeta:        metav1.ObjectMeta{Name: "target"},
		KubernetesVersion: "v1.36.4",
		Status: corev1.ClusterStatus{
			Phase:   corev1.ClusterUpgradeFailed,
			Upgrade: &corev1.UpgradeStatus{Stage: "Failed", OperationName: "upgrade-1", TargetVersion: "v1.37.0"},
		},
	}
	operator.EXPECT().GetClusterEx(gomock.Any(), "target", "0").Return(cluster, nil)
	h := &handler{clusterOperator: operator}
	ws := new(restful.WebService).Path("/").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
	ws.Route(ws.PUT("/clusters/{name}/nodes").To(h.AddOrRemoveNodes))
	container := restful.NewContainer()
	container.Add(ws)
	req := httptest.NewRequest(http.MethodPut, "/clusters/target/nodes", strings.NewReader(`{"operation":"add","role":"worker","nodes":[{"id":"new-worker"}]}`))
	req.Header.Set("Content-Type", restful.MIME_JSON)
	res := httptest.NewRecorder()
	container.ServeHTTP(res, req)
	if res.Code != http.StatusConflict || !strings.Contains(res.Body.String(), "upgrade-1") {
		t.Fatalf("expected conflict identifying the unresolved upgrade: status=%d body=%s", res.Code, res.Body.String())
	}
}

func TestAddNodesChecksInstallDirectoriesBeforeWriting(t *testing.T) {
	for _, role := range []string{"master", "worker"} {
		t.Run(role, func(t *testing.T) {
			operator := mock.NewMockOperator(gomock.NewController(t))
			cluster := &corev1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "target-uid", Labels: map[string]string{common.LabelTopologyRegion: "default"}},
				KubernetesVersion: "v1.36.4", Masters: corev1.WorkerNodeList{{ID: "target-master"}}, Workers: corev1.WorkerNodeList{{ID: "target-worker"}}}
			var err error
			cluster.Status.PackagePlan, err = delivery.EncodeResolvedArtifactPlan(&delivery.ResolvedArtifactPlan{KubernetesVersion: cluster.KubernetesVersion, Arch: "amd64"})
			require.NoError(t, err)
			cluster.Etcd.DataDir = "/srv/KC-etcd"
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "new-node", UID: "new-uid", Labels: map[string]string{common.LabelTopologyRegion: "default"}},
				Status: corev1.NodeStatus{Ipv4DefaultIP: "192.0.2.10", NodeInfo: corev1.NodeSystemInfo{Arch: "amd64"}}}
			operator.EXPECT().GetClusterEx(gomock.Any(), "target", "0").Return(cluster, nil).Times(3)
			operator.EXPECT().GetNodeEx(gomock.Any(), node.Name, "0").Return(node, nil).Times(6)
			h := &handler{clusterOperator: operator, operationV2Store: &backupTestOperations{}, genericConfig: &generic.ServerRunOptions{}}
			probes, dirty := 0, true
			masterReads := 0
			if role == "worker" {
				master := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "target-master"},
					Status:     corev1.NodeStatus{NodeIpv4DefaultIP: "192.0.2.11"},
				}
				operator.EXPECT().GetNodeEx(gomock.Any(), "target-master", "0").DoAndReturn(func(context.Context, string, string) (*corev1.Node, error) {
					masterReads++
					require.Equal(t, masterReads+1, probes, "read the master after a successful directory check")
					return master, nil
				}).Times(2)
			}
			operator.EXPECT().GetNode(gomock.Any(), node.Name).DoAndReturn(func(context.Context, string) (*corev1.Node, error) {
				require.Equal(t, 3, probes, "admission must finish before marking the node")
				return node.DeepCopy(), nil
			})
			operator.EXPECT().UpdateNode(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *corev1.Node) (*corev1.Node, error) {
				require.Equal(t, node.Name, got.Name)
				require.Equal(t, "true", got.Annotations[common.AnnotationOriginNode])
				return got, nil
			})
			operator.EXPECT().UpdateCluster(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *corev1.Cluster) (*corev1.Cluster, error) {
				require.Equal(t, 3, probes)
				require.Len(t, got.PendingOperations, 1)
				require.Equal(t, corev1.ClusterUpdating, got.Status.Phase)
				return got, nil
			})
			h.preflightClient = &http.Client{Transport: preflightRoundTripper(func(req *http.Request) (*http.Response, error) {
				probes++
				var input agentclient.NodePreflightRequest
				require.NoError(t, json.NewDecoder(req.Body).Decode(&input))
				require.Equal(t, "192.0.2.10", req.URL.Hostname())
				require.Nil(t, input.Containerd)
				require.Empty(t, input.DataPaths)
				require.NotNil(t, input.InstallDirectories)
				if role == "master" {
					require.Equal(t, cluster.Etcd.DataDir, input.InstallDirectories.Etcd)
				} else {
					require.Empty(t, input.InstallDirectories.Etcd)
				}
				check := corev1.PreflightCheck{Name: "installDirectories", Status: corev1.PreflightPassed}
				if dirty {
					check.Status, check.Reason = corev1.PreflightFailed, "/etc/kubernetes/admin.conf already exists"
				}
				data, marshalErr := json.Marshal([]corev1.PreflightCheck{check})
				require.NoError(t, marshalErr)
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
			})}
			ws := new(restful.WebService).Path("/").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
			ws.Route(ws.PUT("/clusters/{name}/nodes").To(h.AddOrRemoveNodes))
			container := restful.NewContainer()
			container.Add(ws)
			body := `{"operation":"add","role":"` + role + `","nodes":[{"id":"target-` + role + `"},{"id":"new-node"}]}`
			for i, status := range []int{http.StatusBadRequest, http.StatusOK, http.StatusOK} {
				path := "/clusters/target/nodes"
				if i == 1 {
					path += "?dryRun=true"
				}
				request := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
				request.Header.Set("Content-Type", restful.MIME_JSON)
				response := httptest.NewRecorder()
				container.ServeHTTP(response, request)
				require.Equal(t, status, response.Code, response.Body.String())
				if role == "worker" {
					require.Equal(t, i, masterReads)
				}
				if dirty {
					require.Contains(t, response.Body.String(), node.Name)
					require.Contains(t, response.Body.String(), "/etc/kubernetes/admin.conf")
				}
				dirty = false
			}
			require.Equal(t, 3, probes)
			require.Equal(t, []string{"target-master"}, cluster.Masters.GetNodeIDs())
			require.Equal(t, []string{"target-worker"}, cluster.Workers.GetNodeIDs())
			require.Empty(t, cluster.PendingOperations)
		})
	}
}

func TestAddNodesRejectsNodeOwnedByAnotherCluster(t *testing.T) {
	for _, role := range []string{"master", "worker"} {
		t.Run(role, func(t *testing.T) {
			operator := mock.NewMockOperator(gomock.NewController(t))
			cluster := &corev1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "target-uid", Labels: map[string]string{common.LabelTopologyRegion: "default"}}, Masters: corev1.WorkerNodeList{{ID: "target-master"}}, Status: corev1.ClusterStatus{Phase: corev1.ClusterRunning}}
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "occupied", Labels: map[string]string{common.LabelNodeRole: role, common.LabelClusterName: "other-cluster", common.LabelTopologyRegion: "default"}}, Status: corev1.NodeStatus{Ipv4DefaultIP: "192.0.2.10"}}
			operator.EXPECT().GetClusterEx(gomock.Any(), "target", "0").Return(cluster, nil)
			operator.EXPECT().GetNodeEx(gomock.Any(), "occupied", "0").Return(node, nil)
			h := &handler{clusterOperator: operator, operationV2Store: &backupTestOperations{}}
			ws := new(restful.WebService).Path("/").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
			ws.Route(ws.PUT("/clusters/{name}/nodes").To(h.AddOrRemoveNodes))
			container := restful.NewContainer()
			container.Add(ws)
			req := httptest.NewRequest(http.MethodPut, "/clusters/target/nodes", strings.NewReader(`{"operation":"add","role":"worker","nodes":[{"id":"occupied"}]}`))
			req.Header.Set("Content-Type", restful.MIME_JSON)
			res := httptest.NewRecorder()
			container.ServeHTTP(res, req)
			if res.Code != http.StatusBadRequest || !strings.Contains(res.Body.String(), "already in use") {
				t.Fatalf("occupied %s must be rejected before cluster or node writes: status=%d body=%s", role, res.Code, res.Body.String())
			}
		})
	}
}
