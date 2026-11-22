package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"

	agentoperation "github.com/kubeclipper/kubeclipper/pkg/agent/operationv2"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	operations "github.com/kubeclipper/kubeclipper/pkg/scheme/operations/v1alpha1"
	"github.com/kubeclipper/kubeclipper/pkg/simple/client/kc"
	"github.com/kubeclipper/kubeclipper/pkg/utils/preflight"
)

func verifyOCINodePreflight(ctx context.Context, client *kc.Client, request *corev1.Cluster,
	agent corev1.Node, host string, installTimeout time.Duration) *operations.Operation {
	hostname := runOCIHostCommand(ctx, host, "hostname")
	Expect(hostname).To(Equal(agent.Status.NodeInfo.Hostname))
	Expect(hostname).To(MatchRegexp(`^[a-z0-9][a-z0-9.-]*$`))
	Expect(request.Name).To(MatchRegexp(`^oci-e2e-[a-f0-9-]+$`))
	// A small, dedicated mount triggers the real free-space check without filling a disk.
	const readiness = "nodeReadinessPrecheck"
	mount := "/var/tmp/" + request.Name + "-etcd"
	request.Etcd.DataDir = mount
	services := strings.Fields(runOCIHostCommand(ctx, host, `for name in chrony chronyd ntp ntpd systemd-timesyncd; do
  if systemctl is-active --quiet "$name"; then systemctl show -p Id --value "$name"; fi
done | sort -u`))
	Expect(services).NotTo(BeEmpty())
	for _, service := range services {
		Expect(service).To(MatchRegexp(`^(chrony|chronyd|ntp|ntpd|systemd-timesyncd)\.service$`))
	}
	serviceArgs := strings.Join(services, " ")
	// These actions are only run after checking this is the assigned, idle test VM.
	ginkgo.By("Submitting a real install while the configured etcd path has insufficient free space")
	unmount := "if mountpoint -q " + mount + "; then umount -- " + mount + "; fi; if test -d " + mount + "; then rmdir -- " + mount + "; fi"
	var installed *corev1.Cluster
	var failed *operations.Operation
	func() {
		runOCIHostCommand(ctx, host, "sudo -n mkdir -- "+mount)
		defer runOCIHostCommand(context.Background(), host, "sudo -n /bin/sh -c '"+unmount+"'")
		runOCIHostCommand(ctx, host, "sudo -n systemd-run --quiet --unit="+request.Name+"-disk-restore --on-active=3m /bin/sh -c '"+unmount+"'")
		defer runOCIHostCommand(context.Background(), host, "sudo -n systemctl stop "+request.Name+"-disk-restore.timer")
		runOCIHostCommand(ctx, host, "sudo -n mount -t tmpfs -o size=32m tmpfs "+mount+" && mountpoint -q "+mount)
		_, err := client.CreateCluster(ctx, request)
		Expect(err).NotTo(HaveOccurred(), "failure must be recorded after admission")
		result, err := client.DescribeCluster(ctx, request.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(result.Items).To(HaveLen(1))
		installed = &result.Items[0]
		Expect(installed.Etcd.DataDir).To(Equal(request.Etcd.DataDir))
		failed = waitForOCIOperationTerminal(ctx, client, installed.UID, corev1.OperationCreateCluster, "", 2*time.Minute)
		assertOCIPreflightFailure(ctx, client, failed, agent, readiness, "insufficient disk space for "+request.Etcd.DataDir)
	}()
	runOCIHostCommand(ctx, host, "test ! -e "+mount)

	ginkgo.By("Disabling the real time service on the test VM and observing the next retry fail")
	previous := failed
	func() {
		runOCIHostCommand(ctx, host, "sudo -n systemd-run --quiet --on-active=3m /bin/systemctl start "+serviceArgs)
		defer runOCIHostCommand(context.Background(), host, "sudo -n systemctl start "+serviceArgs)
		runOCIHostCommand(ctx, host, "sudo -n systemctl stop "+serviceArgs)
		for _, service := range services {
			runOCIHostCommand(ctx, host, "! systemctl is-active --quiet "+service)
		}
		failed = retryOCINodePreflight(ctx, client, previous, 2*time.Minute)
		assertOCIPreflightFailure(ctx, client, failed, agent, readiness, "no supported time synchronization service is running")
	}()
	for _, service := range services {
		runOCIHostCommand(ctx, host, "systemctl is-active --quiet "+service)
	}
	waitForOCIPreflightTimeSync(ctx, host)

	ginkgo.By("Rejecting an invalid kernel hostname on the same Agent")
	previous = failed
	func() {
		runOCIHostCommand(ctx, host, "sudo -n systemd-run --quiet --on-active=3m /bin/hostname "+hostname)
		defer runOCIHostCommand(context.Background(), host, "sudo -n hostname "+hostname)
		runOCIHostCommand(ctx, host, `sudo -n /usr/bin/python3 -c 'import socket; socket.sethostname("kc_e2e_invalid")' && test "$(hostname)" = kc_e2e_invalid`)
		failed = retryOCINodePreflight(ctx, client, previous, 2*time.Minute)
		assertOCIPreflightFailure(ctx, client, failed, agent, readiness, "invalid Kubernetes node hostname: kc_e2e_invalid")
	}()
	Expect(runOCIHostCommand(ctx, host, "hostname")).To(Equal(hostname))

	ginkgo.By("Allowing node readiness to pass, then observing kubeadm reject the occupied API port")
	unit := request.Name + "-port"
	previous = failed
	func() {
		const bind = "import socket,time; s=socket.socket(); s.bind(('0.0.0.0',6443)); s.listen(); time.sleep(86400)"
		Expect(runOCIHostCommand(ctx, host, `ss -Hln 'sport = :6443'`)).To(BeEmpty())
		runOCIHostCommand(ctx, host, fmt.Sprintf("sudo -n systemd-run --quiet --unit=%s --property=RuntimeMaxSec=%ds /usr/bin/python3 -c %q", unit, int((installTimeout+time.Minute).Seconds()), bind))
		defer runOCIHostCommand(context.Background(), host, "sudo -n systemctl stop "+unit)
		Eventually(func() string {
			return runOCIHostCommand(ctx, host, `sudo -n ss -Hltnp 'sport = :6443'`)
		}, 15*time.Second, time.Second).Should(ContainSubstring("python3"))
		failed = retryOCINodePreflight(ctx, client, previous, installTimeout)
		assertOCIPreflightFailure(ctx, client, failed, agent, "initControlPlane", "Port-6443")
	}()
	Expect(runOCIHostCommand(ctx, host, `ss -Hln 'sport = :6443'`)).To(BeEmpty())

	ginkgo.By("Retrying after repair and checking that the same Operation succeeds")
	completed := retryOCINodePreflight(ctx, client, failed, installTimeout)
	Expect(completed.Status.Phase).To(Equal(operations.OperationSucceeded))
	expectSameOCIOperationPlan(completed, failed)
	current, err := client.DescribeCluster(ctx, request.Name)
	Expect(err).NotTo(HaveOccurred())
	Expect(current.Items).To(HaveLen(1))
	Expect(current.Items[0].UID).To(Equal(installed.UID))
	return completed
}

func waitForOCIPreflightTimeSync(ctx context.Context, host string) {
	// Poll the same real time provider without changing the VM clock.
	command := "{ (\n" + preflight.TimeSyncCommand + "\n); } >/dev/null 2>&1 && echo synchronized || true"
	Eventually(func() string {
		return runOCIHostCommand(ctx, host, command)
	}, 2*time.Minute, 2*time.Second).Should(Equal("synchronized"))
}

func retryOCINodePreflight(ctx context.Context, client *kc.Client, previous *operations.Operation, timeout time.Duration) *operations.Operation {
	Expect(runOCICommand(ctx, "operation", "retry", previous.Name)).To(ContainSubstring("retry requested"))
	generation := previous.Spec.RetryGeneration + 1
	Eventually(func() (int64, error) {
		current, err := client.DescribeOperation(ctx, previous.Name)
		if err != nil {
			return 0, err
		}
		return current.Status.ObservedRetryGeneration, nil
	}, time.Minute, time.Second).Should(Equal(generation))
	current := waitForOCIOperationTerminal(ctx, client, previous.Spec.TargetRef.UID, corev1.OperationCreateCluster, previous.Name, timeout)
	Expect(current.UID).To(Equal(previous.UID))
	Expect(current.Spec.RetryGeneration).To(Equal(generation))
	return current
}

func assertOCIPreflightFailure(ctx context.Context, client *kc.Client, operation *operations.Operation,
	agent corev1.Node, step, message string) {
	Expect(operation.Status.Phase).To(Equal(operations.OperationFailed))
	Expect(operation.Status.Reason).To(Equal(operations.OperationReasonStepFailed))
	tasks, err := client.ListOperationTasks(ctx, string(operation.UID))
	Expect(err).NotTo(HaveOccurred())
	found := false
	for _, task := range tasks.Items {
		if task.Spec.RetryGeneration != operation.Spec.RetryGeneration || task.Status.Phase != operations.TaskFailed {
			continue
		}
		Expect(task.Spec.NodeRef.UID).To(Equal(agent.UID))
		Expect(task.Spec.OperationRef.UID).To(Equal(operation.UID))
		var payload agentoperation.CommandStepPayload
		Expect(json.Unmarshal(task.Spec.Payload.Raw, &payload)).To(Succeed())
		Expect(payload.Step.Name).To(Equal(step))
		log, err := client.GetOperationTaskLog(ctx, task.Name, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(log.Content).To(ContainSubstring(message))
		found = true
	}
	Expect(found).To(BeTrue(), "expected a recorded failure for %s on %s in retry generation %d", step, agent.Name, operation.Spec.RetryGeneration)
}
