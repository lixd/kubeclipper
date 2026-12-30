package operationv2

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/golang/mock/gomock"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"

	agent "github.com/kubeclipper/kubeclipper/pkg/agent/operationv2"
	mock "github.com/kubeclipper/kubeclipper/pkg/models/cluster/mock"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"
	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	operations "github.com/kubeclipper/kubeclipper/pkg/scheme/operations/v1alpha1"
)

func TestMaintenanceRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                                               string
		original, unhealthy, replaced, takeover, uncertain bool
	}{
		{name: "owned"}, {name: "already cordoned", original: true}, {name: "not ready", unhealthy: true}, {name: "replacement", replaced: true}, {name: "operator takeover", takeover: true}, {name: "unknown attempt", uncertain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			u := &v1.UpgradeStatus{OperationName: "upgrade", SourceVersion: "v1.36.4", TargetVersion: "v1.37.0"}
			n := &v1.UpgradeNodeStatus{Hostname: "worker", KubernetesUID: "uid", OriginallyUnschedulable: tc.original, MaintenanceOwner: "upgrade", Step: "DrainNode"}
			node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "uid", Annotations: map[string]string{MaintenanceAnnotation: "upgrade"}}}
			node.Spec.Unschedulable = true
			node.Status.NodeInfo.KubeletVersion = u.SourceVersion
			if !tc.unhealthy {
				node.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
			}
			if tc.replaced {
				node.UID = "new"
			}
			if tc.takeover || tc.original {
				delete(node.Annotations, MaintenanceAnnotation)
			}
			client := fake.NewSimpleClientset(node).CoreV1()
			err := recoverNode(ctx, client, u, n, false, tc.uncertain)
			if (tc.unhealthy || tc.replaced || tc.uncertain) && err == nil {
				t.Fatal("unsafe recovery reported success")
			}
			observed, _ := client.Nodes().Get(ctx, "worker", metav1.GetOptions{})
			if observed.Spec.Unschedulable != (tc.name != "owned") {
				t.Fatalf("unexpected scheduling state %v, err %v", observed.Spec.Unschedulable, err)
			}
			if tc.name == "owned" {
				if err != nil {
					t.Fatal(err)
				}
				if err = recoverNode(ctx, client, u, n, false, false); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func upgradeFixture(t *testing.T) (*v1.Cluster, *mock.MockOperator) {
	t.Helper()
	store := mock.NewMockOperator(gomock.NewController(t))
	reg := v1.RegistrySpec{Host: "private.example", Scheme: "https", RepositoryPrefix: "private/images"}
	store.EXPECT().GetRegistry(gomock.Any(), "images").Return(&v1.Registry{RegistrySpec: reg}, nil).AnyTimes()
	c := &v1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", UID: "cluster-id"}, ImageRegistry: "images", KubernetesVersion: "v1.36.4"}
	reg.RepositoryPrefix = ""
	c.Status.Registries = []v1.RegistrySpec{reg}
	c.Status.PackagePlan = &runtime.RawExtension{Raw: []byte(`{"kubernetesVersion":"v1.36.4"}`)}
	u := &v1.UpgradeStatus{OperationName: "upgrade", SourceVersion: c.KubernetesVersion, TargetVersion: "v1.37.0", Format: UpgradeFormat, Timeout: "3600", TargetPlan: &runtime.RawExtension{Raw: []byte(`{"kubernetesVersion":"v1.37.0", "arch":"amd64","components":[{"name":"k8s","kind":"k8s","slot":"k8s","version":"v1.37.0","arch":"amd64","transport":{"type":"oci","ref":"private.example/k8s:v1.37.0","digest":"sha256:abc"}}]}`)}}
	c.Status.Upgrade = u
	return c, store
}

func TestUpgradeRebuildAfterStorageRoundTrip(t *testing.T) {
	ctx := context.Background()
	c, store := upgradeFixture(t)
	c.Masters = v1.WorkerNodeList{{ID: "master"}}
	u := c.Status.Upgrade
	u.SingleNodeMaintenance = true
	node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "master", UID: "node-id"}}
	node.Status.NodeInfo.Hostname = "master"
	node.Status.NodeInfo.Arch = "amd64"
	node.Status.Ipv4DefaultIP = "10.0.0.2"
	store.EXPECT().GetNodeEx(gomock.Any(), "master", "").Return(node, nil).AnyTimes()
	inputs, err := ReadUpgradeInputs(ctx, c, store)
	if err != nil {
		t.Fatal(err)
	}
	op, err := inputs.Build(ctx, c, u)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	restored := new(v1.Cluster)
	if err = json.Unmarshal(raw, restored); err != nil {
		t.Fatal(err)
	}
	inputs, err = ReadUpgradeInputs(ctx, restored, store)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := inputs.Build(ctx, restored, restored.Status.Upgrade)
	if err != nil {
		t.Fatal(err)
	}
	if !MatchesUpgrade(restored, op) || digest(op.Spec.Steps) != digest(replay.Spec.Steps) {
		t.Fatal("reservation mismatch after storage round trip")
	}
	var payload agent.CommandStepPayload
	if err = json.Unmarshal(replay.Spec.Steps[2].Payload.Raw, &payload); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(payload.Step.Commands[0].Template.Data), "private.example/private/images") {
		t.Fatal("lost private prefix")
	}
	restored.Status.Upgrade = nil
	restored.Status.Phase = v1.ClusterRunning
	restored.ResourceVersion = "1"
	storage := &admissionStorage{cluster: restored.DeepCopy(), clusterTimeout: true}
	var wg sync.WaitGroup
	names := make(chan string, 2)
	for _, id := range []string{"a", "b"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			local := restored.DeepCopy()
			in, readErr := ReadUpgradeInputs(ctx, local, store)
			if readErr != nil {
				t.Error(readErr)
				return
			}
			request := *u
			request.OperationName = id
			request.InputDigest = ""
			request.Nodes = nil
			if _, buildErr := in.Build(ctx, local, &request); buildErr != nil {
				t.Error(buildErr)
				return
			}
			winner, reserveErr := ReserveUpgrade(ctx, storage, local, in, &request)
			if reserveErr != nil {
				t.Error(reserveErr)
				return
			}
			names <- winner.OperationName
		}(id)
	}
	wg.Wait()
	close(names)
	if storage.writes != 1 || len(names) != 2 || <-names != <-names {
		t.Fatal("concurrent upgrades failed to converge")
	}
	restored.Status.Upgrade = u
	op.Annotations[common.AnnotationUpgradePackagePlan] = "{}"
	if MatchesUpgrade(restored, op) {
		t.Fatal("accepted mismatched plan")
	}
	node.UID = "replaced"
	if _, err = inputs.Build(ctx, restored, restored.Status.Upgrade); err == nil {
		t.Fatal("accepted replaced node")
	}
}

func TestUpgradeNodeNameAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, workerHostname, workerIP, want, wantErr string
		ipAsName                                      bool
	}{
		{name: "hostname", workerHostname: "worker", want: "worker"},
		{name: "IP", workerHostname: "worker", workerIP: "192.0.2.3", ipAsName: true, want: "192.0.2.3"},
		{name: "same hostname", workerHostname: "master", workerIP: "192.0.2.3", ipAsName: true, want: "192.0.2.3"},
		{name: "duplicate hostname", workerHostname: "master", wantErr: "invalid upgrade node"},
		{name: "duplicate IP", workerHostname: "worker", workerIP: "192.0.2.2", ipAsName: true, wantErr: "invalid upgrade node"},
		{name: "missing IP", workerHostname: "worker", ipAsName: true, wantErr: "IPv4"},
		{name: "malformed IP", workerHostname: "worker", workerIP: "not-an-ip", ipAsName: true, wantErr: "IPv4"},
		{name: "IPv6", workerHostname: "worker", workerIP: "2001:db8::3", ipAsName: true, wantErr: "IPv4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, store := upgradeFixture(t)
			c.Kubelet.IPAsName = tc.ipAsName
			master, worker := addUpgradeNodes(c, store, tc.workerHostname, tc.workerIP)
			masterBefore, workerBefore := master.DeepCopy(), worker.DeepCopy()
			inputs, err := ReadUpgradeInputs(context.Background(), c, store)
			if !reflect.DeepEqual(master, masterBefore) || !reflect.DeepEqual(worker, workerBefore) {
				t.Fatal("selection modified an original agent")
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || !strings.Contains(err.Error(), "agent-worker") {
					t.Fatalf("expected %q for agent-worker, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantMaster := "master"
			if tc.ipAsName {
				wantMaster = "192.0.2.2"
			}
			if m, w := inputs.Metadata.Masters[0].Hostname, inputs.Metadata.Workers[0].Hostname; m != wantMaster || w != tc.want {
				t.Fatalf("selected master %q and worker %q, want %q and %q", m, w, wantMaster, tc.want)
			}
		})
	}
}

func addUpgradeNodes(c *v1.Cluster, store *mock.MockOperator, workerHostname, workerIP string) (*v1.Node, *v1.Node) {
	master := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "agent-master", UID: "kc-master"}}
	worker := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "agent-worker", UID: "kc-worker"}}
	master.Status.NodeInfo.Hostname, worker.Status.NodeInfo.Hostname = "master", workerHostname
	master.Status.NodeInfo.Arch, worker.Status.NodeInfo.Arch = "amd64", "amd64"
	master.Status.Ipv4DefaultIP, worker.Status.Ipv4DefaultIP = "10.0.0.2", "10.0.0.3"
	master.Status.NodeIpv4DefaultIP, worker.Status.NodeIpv4DefaultIP = "192.0.2.2", workerIP
	c.Masters, c.Workers = v1.WorkerNodeList{{ID: master.Name}}, v1.WorkerNodeList{{ID: worker.Name}}
	for _, node := range []*v1.Node{master, worker} {
		store.EXPECT().GetNodeEx(gomock.Any(), node.Name, "").Return(node, nil).AnyTimes()
	}
	return master, worker
}

func TestUpgradeIPNamedPlan(t *testing.T) {
	ctx := context.Background()
	c, store := upgradeFixture(t)
	addUpgradeNodes(c, store, "worker", "192.0.2.3")
	master := operations.NodeReference{Name: "agent-master", UID: "kc-master", IP: "10.0.0.2"}
	worker := operations.NodeReference{Name: "agent-worker", UID: "kc-worker", IP: "10.0.0.3"}
	c.Kubelet.IPAsName = true
	c.Kubelet.NodeIP = "192.0.2.99"
	inputs, err := ReadUpgradeInputs(ctx, c, store)
	if err != nil {
		t.Fatal(err)
	}
	u := c.Status.Upgrade
	op, err := inputs.Build(ctx, c, u)
	if err != nil {
		t.Fatal(err)
	}

	checkIPNamedUpgradeTargets(t, u, readUpgradePlan(t, op), master, worker)

	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var restored v1.Cluster
	if err = json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	replayInputs, err := ReadUpgradeInputs(ctx, &restored, store)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := replayInputs.Build(ctx, &restored, restored.Status.Upgrade)
	if err != nil {
		t.Fatal(err)
	}
	if !MatchesUpgrade(&restored, op) || restored.Status.Upgrade.InputDigest != u.InputDigest ||
		digest(replay.Spec.Steps) != u.StepsDigest || !reflect.DeepEqual(restored.Status.Upgrade.Nodes, u.Nodes) {
		t.Fatal("IP-named reservation changed after storage round trip")
	}

	// Recreate the previous builder's hostname snapshot on the same IP-named cluster.
	inputs.Metadata.Masters[0].Hostname, inputs.Metadata.Workers[0].Hostname = "master", "worker"
	frozen := *u
	frozen.Stage = "Reserved"
	frozen.InputDigest, frozen.Nodes = "", nil
	legacyCluster := restored.DeepCopy()
	legacyCluster.Status.Phase = v1.ClusterUpgrading
	legacyCluster.Status.Upgrade = &frozen
	legacyOp, err := inputs.Build(ctx, legacyCluster, &frozen)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen.Nodes) != 2 || frozen.Nodes[0].Hostname != "master" || frozen.Nodes[1].Hostname != "worker" {
		t.Fatalf("legacy plan did not freeze hostnames: %+v", frozen.Nodes)
	}
	if frozen.StepsDigest != digest(legacyOp.Spec.Steps) || frozen.StepsDigest == u.StepsDigest {
		t.Fatal("legacy hostname steps and new IP steps must have different digests")
	}
	legacySteps := readUpgradePlan(t, legacyOp)
	checkUpgradeDrain(t, legacySteps, "master", master)
	checkUpgradeDrain(t, legacySteps, "worker", master)

	before := legacyCluster.DeepCopy().Status.Upgrade
	candidate, err := replayInputs.Build(ctx, legacyCluster, &frozen)
	if candidate != nil || err == nil || !strings.Contains(err.Error(), "reserved upgrade inputs changed") {
		t.Fatalf("expected original digest conflict, got %v", err)
	}
	if !reflect.DeepEqual(legacyCluster.Status.Upgrade, before) {
		t.Fatal("digest conflict changed the legacy reservation")
	}
}

type upgradePlanStep struct {
	targets  []operations.NodeReference
	commands []v1.Command
}

func readUpgradePlan(t *testing.T, op *operations.Operation) map[string]upgradePlanStep {
	t.Helper()
	steps := make(map[string]upgradePlanStep)
	for _, step := range op.Spec.Steps {
		var payload agent.CommandStepPayload
		if err := json.Unmarshal(step.Payload.Raw, &payload); err != nil {
			t.Fatal(err)
		}
		name := payload.Step.Name
		if _, exists := steps[name]; exists {
			t.Fatalf("duplicate upgrade step name %q", name)
		}
		steps[name] = upgradePlanStep{targets: step.Targets, commands: payload.Step.Commands}
	}
	return steps
}

func checkUpgradeDispatch(t *testing.T, steps map[string]upgradePlanStep, name string, executor operations.NodeReference) []v1.Command {
	t.Helper()
	step := steps[name]
	if !slices.Equal(step.targets, []operations.NodeReference{executor}) {
		t.Fatalf("step %s targets %+v, want %+v", name, step.targets, executor)
	}
	return step.commands
}

func checkUpgradeDrain(t *testing.T, steps map[string]upgradePlanStep, nodeName string, executor operations.NodeReference) {
	t.Helper()
	drain := checkUpgradeDispatch(t, steps, "DrainNode-"+nodeName, executor)
	if len(drain) != 1 || len(drain[0].ShellCommand) < 3 || !slices.Equal(drain[0].ShellCommand[:3], []string{"kubectl", "drain", nodeName}) {
		t.Fatalf("expected kubectl drain %s, got %+v", nodeName, drain)
	}
}

func checkIPNamedUpgradeTargets(t *testing.T, u *v1.UpgradeStatus, steps map[string]upgradePlanStep, master, worker operations.NodeReference) {
	t.Helper()
	if len(u.Nodes) != 2 {
		t.Fatalf("upgrade status contains %d nodes, want 2", len(u.Nodes))
	}
	for i, tc := range []struct {
		name, upgradeStep, upgradeCommand string
		agent                             operations.NodeReference
	}{
		{name: "192.0.2.2", upgradeStep: "UpgradeControlPlane", upgradeCommand: "kubeadm upgrade apply", agent: master},
		{name: "192.0.2.3", upgradeStep: "UpgradeWorker", upgradeCommand: "kubeadm upgrade node", agent: worker},
	} {
		status := &u.Nodes[i]
		if status.Hostname != tc.name || status.UID != string(tc.agent.UID) || status.Master != (i == 0) {
			t.Fatalf("unexpected frozen node %+v, want name %q and agent UID %s", status, tc.name, tc.agent.UID)
		}
		checkUpgradeDrain(t, steps, tc.name, master)
		checkUpgradeDispatch(t, steps, "InstallUpgradePackage-"+tc.name, tc.agent)
		checkUpgradeDispatch(t, steps, "RestartKubelet-"+tc.name, tc.agent)
		upgrade := checkUpgradeDispatch(t, steps, tc.upgradeStep+"-"+tc.name, tc.agent)
		verify := checkUpgradeDispatch(t, steps, "VerifyUpgrade-"+tc.name, master)
		if len(upgrade) != 1 || len(verify) != 1 {
			t.Fatalf("expected one upgrade and one verify command for %s", tc.name)
		}
		upgradeShell, verifyShell := strings.Join(upgrade[0].ShellCommand, " "), strings.Join(verify[0].ShellCommand, " ")
		node := `node="` + tc.name + `"`
		if !strings.Contains(upgradeShell, tc.upgradeCommand) ||
			!strings.Contains(verifyShell, node) || !strings.Contains(verifyShell, `kubectl get node "$node"`) {
			t.Fatalf("wrong upgrade or verify command for %s", tc.name)
		}
		if status.Master && (!strings.Contains(upgradeShell, node) ||
			!strings.Contains(upgradeShell, `local_ip="192.0.2.2"`) ||
			!strings.Contains(verifyShell, `local_ip="192.0.2.2"`) ||
			!strings.Contains(verifyShell, `pod/kube-apiserver-$node`)) {
			t.Fatal("control-plane upgrade and verify must use its node-network address")
		}

		live := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: tc.name, UID: "kubernetes-uid"}}
		live.Status.NodeInfo.KubeletVersion = u.SourceVersion
		live.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
		objects := []runtime.Object{live}
		if status.Master {
			objects = append(objects, &core.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "kube-apiserver-" + tc.name, Namespace: "kube-system"},
				Spec:       core.PodSpec{NodeName: tc.name},
				Status:     core.PodStatus{ContainerStatuses: []core.ContainerStatus{{Name: "kube-apiserver", Ready: true, Image: "kube-apiserver:" + u.SourceVersion}}},
			})
		}
		snapshot := *status
		client := fake.NewSimpleClientset(objects...).CoreV1()
		if _, err := observe(context.Background(), client, u, &snapshot); err != nil {
			t.Fatal(err)
		}
		if !snapshot.Ready || snapshot.KubernetesUID != string(live.UID) || (status.Master && snapshot.APIVersion != u.SourceVersion) {
			t.Fatalf("wrong live observation for %s: %+v", tc.name, snapshot)
		}
	}
}

func TestOnlyRecoveredPreflightCanReset(t *testing.T) {
	u := &v1.UpgradeStatus{Stage: "Failed", SourceVersion: "v1.36.4", Nodes: []v1.UpgradeNodeStatus{{KubernetesUID: "a", Ready: true, Recovery: "Restored", KubeletVersion: "v1.36.4"}}}
	if !UpgradeUnchanged(u) {
		t.Fatal("blocked safe preflight reset")
	}
	n := &u.Nodes[0]
	for _, step := range []string{"InstallUpgradePackage", "UpgradeControlPlane", "RestartKubelet", "VerifyUpgrade"} {
		n.Step = step
		if UpgradeUnchanged(u) {
			t.Fatalf("reset allowed during %s", step)
		}
	}
	n.Step = "DrainNode"
	n.KubeletVersion = "v1.37.0"
	if UpgradeUnchanged(u) {
		t.Fatal("reset allowed with mixed versions")
	}
}

func TestFailedVerificationKeepsCordonUntilRetry(t *testing.T) {
	ctx := context.Background()
	u := &v1.UpgradeStatus{OperationName: "upgrade", SourceVersion: "v1.36.4", TargetVersion: "v1.37.0"}
	n := &v1.UpgradeNodeStatus{Hostname: "worker", KubernetesUID: "uid", MaintenanceOwner: u.OperationName, Step: "VerifyUpgrade"}
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: n.Hostname, UID: "uid", Annotations: map[string]string{MaintenanceAnnotation: u.OperationName}}}
	node.Spec.Unschedulable = true
	node.Status.NodeInfo.KubeletVersion = u.TargetVersion
	node.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
	client := fake.NewSimpleClientset(node).CoreV1()
	for _, success := range []bool{false, true} {
		if err := recoverNode(ctx, client, u, n, success, false); err != nil {
			t.Fatal(err)
		}
		got, err := client.Nodes().Get(ctx, n.Hostname, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		wantOwner := u.OperationName
		if success {
			wantOwner = ""
		}
		if got.Spec.Unschedulable != !success || got.Annotations[MaintenanceAnnotation] != wantOwner {
			t.Fatalf("success=%t: unschedulable=%t, owner=%q", success, got.Spec.Unschedulable, got.Annotations[MaintenanceAnnotation])
		}
	}
}
