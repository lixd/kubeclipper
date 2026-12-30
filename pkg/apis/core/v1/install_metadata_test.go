package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/emicklei/go-restful"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	agentclient "github.com/kubeclipper/kubeclipper/pkg/simple/client/agent"
	"github.com/kubeclipper/kubeclipper/pkg/simple/generic"
)

func TestCreateInstallMetadataAdmission(t *testing.T) {
	const masterIP, workerIP = "192.0.2.41", "192.0.2.42"
	for _, tc := range []struct {
		name, master, worker, other, problem                        string
		labels, defaultMode, workerVIP, duplicateMasters, noWorkers bool
	}{
		{name: "missing master", worker: workerIP, problem: "kc-master"},
		{name: "invalid master", master: "not-an-ip", worker: workerIP, problem: "kc-master"},
		{name: "missing labelled worker", master: masterIP, labels: true, problem: "kc-worker"},
		{name: "IPv6 labelled worker", master: masterIP, worker: "2001:db8::42", labels: true, problem: "kc-worker"},
		{name: "untagged worker shares master name", master: masterIP, worker: masterIP, problem: "kc-master"},
		{name: "untagged worker shares labelled worker name", master: masterIP, worker: workerIP, other: workerIP, labels: true, problem: "kc-worker"},
		{name: "untagged worker without node IP", master: masterIP},
		{name: "hostname mode with unreported worker address", master: masterIP, labels: true, defaultMode: true},
		{name: "direct worker without master address", defaultMode: true, labels: true, problem: "worker API"},
		{name: "VIP worker with non IPv4 master address", master: "2001:db8::41", defaultMode: true, workerVIP: true, problem: "worker API"},
		{name: "duplicate VIP backends in hostname mode", master: masterIP, defaultMode: true, workerVIP: true, duplicateMasters: true, problem: "worker API"},
		{name: "duplicate addresses without worker consumers", master: masterIP, defaultMode: true, workerVIP: true, duplicateMasters: true, noWorkers: true},
	} {
		for _, query := range []string{"?dryRun=true", ""} {
			t.Run(tc.name+query, func(t *testing.T) {
				const registry, version = "registry.example.invalid", "v1.36.4"
				cluster := checkClusterFixture([]string{"172.24.0.0/16"}, []string{"10.96.0.0/12"}, "kc-master")
				cluster.KubernetesVersion = version
				cluster.Annotations = map[string]string{common.AnnotationOnlyInstallKubernetesComp: "true"}
				cluster.Kubelet.IPAsName = !tc.defaultMode
				cluster.Kubelet.NodeIP = "192.0.2.99"
				if tc.workerVIP {
					cluster.Networking.WorkerNodeVip = "169.254.169.100"
				}
				master := installMetadataNode("kc-master", "10.0.0.1")
				// The existing CIDR check reads ListNodes. The operation plan uses the GetNodeEx snapshot.
				listed := []corev1.Node{master}
				master.Status.NodeIpv4DefaultIP = tc.master
				nodes := []corev1.Node{master}
				if !tc.noWorkers {
					worker := installMetadataNode("kc-worker", "10.0.0.2")
					listed = append(listed, worker)
					worker.Status.NodeIpv4DefaultIP = tc.worker
					nodes = append(nodes, worker)
					cluster.Workers = corev1.WorkerNodeList{{ID: worker.Name}}
					if tc.labels {
						cluster.Workers[0].Labels = map[string]string{"pool": "blue"}
					}
				}
				if tc.duplicateMasters {
					peer := installMetadataNode("kc-peer", "10.0.0.4")
					listed = append(listed, peer)
					peer.Status.NodeIpv4DefaultIP = tc.master
					nodes = append(nodes, peer)
					cluster.Masters = append(cluster.Masters, corev1.WorkerNode{ID: peer.Name})
				}
				if tc.other != "" {
					other := installMetadataNode("kc-other", "10.0.0.3")
					listed = append(listed, other)
					other.Status.NodeIpv4DefaultIP = tc.other
					nodes = append(nodes, other)
					cluster.Workers = append(cluster.Workers, corev1.WorkerNode{ID: "kc-other"})
				}
				h, store := newCheckHandler(t, listed)
				for i := range nodes {
					store.EXPECT().GetNodeEx(gomock.Any(), nodes[i].Name, gomock.Any()).Return(&nodes[i], nil).AnyTimes()
				}
				store.EXPECT().GetRegistry(gomock.Any(), cluster.ImageRegistry).Return(&corev1.Registry{
					RegistrySpec: corev1.RegistrySpec{Host: registry, Scheme: "https"},
				}, nil).AnyTimes()
				clusterWrites := 0
				store.EXPECT().CreateCluster(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, c *corev1.Cluster) (*corev1.Cluster, error) {
					clusterWrites++
					c.UID = "cluster-uid"
					return c, nil
				}).AnyTimes()
				h.genericConfig = &generic.ServerRunOptions{}
				configurePreflightTestDelivery(t, h, registry, version, "2.2.4")
				operations := &preflightOperationStore{}
				h.operationV2Store = operations
				var probes atomic.Int32
				h.preflightClient = &http.Client{Transport: preflightRoundTripper(func(req *http.Request) (*http.Response, error) {
					probes.Add(1)
					var input agentclient.NodePreflightRequest
					if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
						return nil, err
					}
					var checks []corev1.PreflightCheck
					for _, name := range []string{"cpu", "memory", "ports", "glibc", "installDirectories"} {
						checks = append(checks, corev1.PreflightCheck{Name: name, Status: corev1.PreflightPassed})
					}
					for _, path := range input.DataPaths {
						checks = append(checks, corev1.PreflightCheck{Name: "disk", Path: path, Status: corev1.PreflightPassed})
					}
					body, err := json.Marshal(checks)
					if err != nil {
						return nil, err
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
				})}
				ws := new(restful.WebService).Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
				ws.Route(ws.POST("/clusters").To(h.CreateClusters))
				api := restful.NewContainer()
				api.Add(ws)
				body, err := json.Marshal(cluster)
				require.NoError(t, err)
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/clusters"+query, bytes.NewReader(body))
				req.Header.Set("Content-Type", restful.MIME_JSON)
				res := httptest.NewRecorder()
				api.ServeHTTP(res, req)

				wantWrites := 0
				if tc.problem != "" {
					assert.Equal(t, http.StatusBadRequest, res.Code, res.Body.String())
					assert.Contains(t, res.Body.String(), tc.problem)
					if tc.duplicateMasters {
						assert.Contains(t, res.Body.String(), "kc-master")
						assert.Contains(t, res.Body.String(), "kc-peer")
						assert.Contains(t, res.Body.String(), masterIP)
					}
					assert.Zero(t, probes.Load())
				} else {
					require.Equal(t, http.StatusOK, res.Code, res.Body.String())
					assert.Equal(t, int32(len(nodes)), probes.Load())
					if query == "" {
						wantWrites = 1
					}
				}
				assert.Equal(t, wantWrites, clusterWrites)
				assert.Equal(t, wantWrites, operations.created)
			})
		}
	}
}

func installMetadataNode(id, ip string) corev1.Node {
	node := checkNodeFixture(id, ip)
	node.UID = types.UID("uid-" + id)
	node.Status.Ipv4DefaultIP = ip
	node.Status.NodeInfo.Hostname = id + "-host"
	node.Status.NodeInfo.Arch = "amd64"
	return node
}
