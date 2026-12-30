package v1

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/emicklei/go-restful"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	delivery "github.com/kubeclipper/kubeclipper/pkg/delivery/apis"
	mock "github.com/kubeclipper/kubeclipper/pkg/models/cluster/mock"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/simple/generic"
)

func TestWorkerAPIAddressAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, operation, role, changedID, changedIP    string
		masters, workers                               int
		vip, ipAsName, reject, readRetained, duplicate bool
	}{
		{name: "add master without backend address", operation: "add", role: "master", masters: 2, workers: 1, vip: true, changedID: "new", reject: true, readRetained: true},
		{name: "add master with no consumers", operation: "add", role: "master", masters: 2, vip: true, changedID: "new"},
		{name: "add first worker with invalid VIP backend", operation: "add", role: "worker", masters: 2, vip: true, changedID: "m2", changedIP: "bad-ip", reject: true, readRetained: true},
		{name: "add worker without direct address or VIP", operation: "add", role: "worker", masters: 1, changedID: "m1", reject: true, readRetained: true},
		{name: "add worker without VIP to multiple masters", operation: "add", role: "worker", masters: 2, changedID: "m2"},
		{name: "remove master with bad retained backend", operation: "remove", role: "master", masters: 3, workers: 1, vip: true, changedID: "m2", changedIP: "2001:db8::12", reject: true, readRetained: true},
		{name: "remove master with no leaver address", operation: "remove", role: "master", masters: 3, workers: 1, vip: true, changedID: "m3", readRetained: true},
		{name: "remove worker with no backend reads", operation: "remove", role: "worker", masters: 3, workers: 1, vip: true, changedID: "m2"},
		{name: "promote without backend address", operation: "convert", role: "master", masters: 2, workers: 2, vip: true, changedID: "w2", reject: true, readRetained: true},
		{name: "promote last worker with no backend reads", operation: "convert", role: "master", masters: 2, workers: 1, vip: true, changedID: "w1"},
		{name: "demote to single master without direct address", operation: "convert", role: "worker", masters: 2, changedID: "m1", reject: true, readRetained: true},
		{name: "demote without reading surviving master twice", operation: "convert", role: "worker", masters: 2, vip: true, ipAsName: true, readRetained: true},
		{name: "add first worker with duplicate VIP backends", operation: "add", role: "worker", masters: 2, vip: true, changedID: "m2", changedIP: "192.0.2.11", reject: true, duplicate: true},
		{name: "remove third master retains duplicate VIP backends", operation: "remove", role: "master", masters: 3, workers: 1, vip: true, changedID: "m2", changedIP: "192.0.2.11", reject: true, duplicate: true},
		{name: "remove conflicting master repairs VIP backends", operation: "remove", role: "master", masters: 3, workers: 1, vip: true, changedID: "m3", changedIP: "192.0.2.11", readRetained: true},
		{name: "promote adds duplicate VIP backend", operation: "convert", role: "master", masters: 2, workers: 2, vip: true, changedID: "w2", changedIP: "192.0.2.11", reject: true, duplicate: true},
		{name: "add duplicate master without consumers", operation: "add", role: "master", masters: 2, vip: true, changedID: "new", changedIP: "192.0.2.11"},
		{name: "add worker without VIP leaves unused duplicate addresses", operation: "add", role: "worker", masters: 2, changedID: "m2", changedIP: "192.0.2.11"},
	} {
		for _, query := range []string{"", "?dryRun=true"} {
			t.Run(tc.name+query, func(t *testing.T) {
				h, reads, writes, ops, target := workerAPIAdmissionFixture(t, tc.operation, tc.role, tc.masters, tc.workers, tc.vip, tc.ipAsName, tc.changedID, tc.changedIP)
				ws := new(restful.WebService).Path("/").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
				ws.Route(ws.PUT("/clusters/{name}/nodes").To(h.AddOrRemoveNodes))
				ws.Route(ws.PUT("/clusters/{name}/nodes/convert").To(h.ConvertNodes))
				api := restful.NewContainer()
				api.Add(ws)
				path, body := "/clusters/demo/nodes", fmt.Sprintf(`"role":%q,"nodes":[{"id":%q}]`, tc.role, target)
				if tc.operation == "convert" {
					path += "/convert"
				} else {
					body += fmt.Sprintf(`,"operation":%q`, tc.operation)
				}
				req := httptest.NewRequest(http.MethodPut, path+query, strings.NewReader("{"+body+"}"))
				req.Header.Set("Content-Type", restful.MIME_JSON)
				res := httptest.NewRecorder()
				api.ServeHTTP(res, req)

				if tc.reject {
					assert.Equal(t, http.StatusBadRequest, res.Code, res.Body.String())
					assert.Contains(t, res.Body.String(), tc.changedID)
					if tc.duplicate {
						assert.Contains(t, res.Body.String(), "m1")
						assert.Contains(t, res.Body.String(), tc.changedIP)
					}
					assert.Equal(t, [3]int{}, *writes, "node marks, cluster writes, and reservations")
				} else {
					require.Equal(t, http.StatusOK, res.Code, res.Body.String())
					want := [3]int{}
					if query == "" {
						want = [3]int{1, 1, 1}
						if tc.operation == "convert" {
							want[0] = 0
						}
					}
					assert.Equal(t, want, *writes)
					if tc.readRetained {
						assert.Equal(t, 1, reads["m1"])
					} else {
						assert.Zero(t, reads["m1"])
						assert.Zero(t, reads["m2"])
					}
				}
				assert.Zero(t, ops.creates)
			})
		}
	}
}

func workerAPIAdmissionFixture(t *testing.T, operation, role string, masters, workers int, vip, ipAsName bool, changedID, changedIP string) (*handler, map[string]int, *[3]int, *backupTestOperations, string) {
	t.Helper()
	const version = "v1.36.4"
	c := &corev1.Cluster{
		ObjectMeta:        metav1.ObjectMeta{Name: "demo", UID: "cluster-uid", ResourceVersion: "1", Labels: map[string]string{common.LabelTopologyRegion: "default"}},
		KubernetesVersion: version,
		Kubelet:           corev1.Kubelet{IPAsName: ipAsName},
	}
	if vip {
		c.Networking.WorkerNodeVip = "169.254.169.100"
	}
	var err error
	c.Status.PackagePlan, err = delivery.EncodeResolvedArtifactPlan(&delivery.ResolvedArtifactPlan{KubernetesVersion: version, Arch: "amd64"})
	require.NoError(t, err)
	nodes := map[string]*corev1.Node{}
	add := func(id string, i int, role string) {
		n := installMetadataNode(id, fmt.Sprintf("10.0.0.%d", i))
		n.Status.NodeIpv4DefaultIP = fmt.Sprintf("192.0.2.%d", i)
		n.Labels = map[string]string{common.LabelTopologyRegion: "default", common.LabelNodeRole: role}
		if id == changedID {
			n.Status.NodeIpv4DefaultIP = changedIP
		}
		nodes[id] = &n
	}
	for i := 1; i <= masters; i++ {
		id := fmt.Sprintf("m%d", i)
		add(id, i+10, "master")
		c.Masters = append(c.Masters, corev1.WorkerNode{ID: id})
	}
	for i := 1; i <= workers; i++ {
		id := fmt.Sprintf("w%d", i)
		add(id, i+20, "worker")
		c.Workers = append(c.Workers, corev1.WorkerNode{ID: id})
	}
	var target string
	switch {
	case operation == "add":
		target = "new"
		add(target, 30, "")
	case operation == "remove" && role == "master", operation == "convert" && role == "worker":
		target = c.Masters[masters-1].ID
	default:
		target = c.Workers[workers-1].ID
	}

	operator := mock.NewMockOperator(gomock.NewController(t))
	operator.EXPECT().GetClusterEx(gomock.Any(), c.Name, "0").Return(c.DeepCopy(), nil)
	reads := map[string]int{}
	read := func(id string) *corev1.Node {
		require.Contains(t, nodes, id)
		return nodes[id].DeepCopy()
	}
	operator.EXPECT().GetNodeEx(gomock.Any(), gomock.Any(), "0").DoAndReturn(func(_ context.Context, id, _ string) (*corev1.Node, error) {
		reads[id]++
		return read(id), nil
	}).AnyTimes()
	operator.EXPECT().GetNode(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id string) (*corev1.Node, error) {
		return read(id), nil
	}).AnyTimes()
	writes := &[3]int{}
	operator.EXPECT().UpdateNode(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, n *corev1.Node) (*corev1.Node, error) {
		writes[0]++
		return n, nil
	}).AnyTimes()
	operator.EXPECT().UpdateCluster(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *corev1.Cluster) (*corev1.Cluster, error) {
		writes[1]++
		writes[2] += len(got.PendingOperations)
		return got, nil
	}).AnyTimes()
	ops := &backupTestOperations{}
	h := &handler{clusterOperator: operator, operationV2Store: ops, genericConfig: &generic.ServerRunOptions{}}
	h.preflightClient = &http.Client{Transport: preflightRoundTripper(func(*http.Request) (*http.Response, error) {
		body := io.NopCloser(strings.NewReader(`[{"name":"installDirectories","status":"passed"}]`))
		return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
	})}
	return h, reads, writes, ops, target
}
