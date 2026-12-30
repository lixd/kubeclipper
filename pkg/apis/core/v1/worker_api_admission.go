package v1

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1/k8s"
)

// MakeCompare has already applied the desired membership to c. Reuse the
// resolved targets and any addresses read by the drain-name check.
func (h *handler) checkWorkerAPIAddresses(ctx context.Context, c *corev1.Cluster, targets []component.Node, nodeAddresses map[string]string, joiningWorker bool) error {
	if len(c.Workers) == 0 {
		return nil
	}
	masterIDs := k8s.WorkerAPIMasterIDs(c, c.Masters.GetNodeIDs(), joiningWorker)
	if len(masterIDs) == 0 {
		return nil
	}
	for _, node := range targets {
		nodeAddresses[node.ID] = node.NodeIPv4
	}
	for _, id := range masterIDs {
		if _, ok := nodeAddresses[id]; ok {
			continue
		}
		node, err := h.clusterOperator.GetNodeEx(ctx, id, "0")
		if err != nil {
			return fmt.Errorf("read control-plane node %q for worker API: %w", id, err)
		}
		nodeAddresses[id] = node.Status.NodeIpv4DefaultIP
	}
	if err := k8s.ValidateWorkerAPIMasters(masterIDs, nodeAddresses); err != nil {
		return apierrors.NewBadRequest(err.Error())
	}
	return nil
}
