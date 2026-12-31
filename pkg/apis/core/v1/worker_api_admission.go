package v1

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/kubeclipper/kubeclipper/pkg/scheme/common"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1/k8s"
)

// MakeCompare has already applied the desired membership to c. Reuse the
// resolved targets.
func (h *handler) checkWorkerAPIAddresses(ctx context.Context, c *corev1.Cluster, targets []component.Node, joiningWorker bool) error {
	if len(c.Workers) == 0 {
		return nil
	}
	_, imported := c.Labels[common.LabelClusterProviderName]
	for i, master := range c.Masters {
		if c.Networking.WorkerNodeVip == "" && !(joiningWorker && i == 0 && (len(c.Masters) == 1 || imported)) {
			continue
		}
		address := ""
		resolved := false
		for _, target := range targets {
			if target.ID == master.ID {
				address, resolved = target.NodeIPv4, true
				break
			}
		}
		if !resolved {
			node, err := h.clusterOperator.GetNodeEx(ctx, master.ID, "0")
			if err != nil {
				return fmt.Errorf("read control-plane node %q for worker API: %w", master.ID, err)
			}
			address = node.Status.NodeIpv4DefaultIP
		}
		if err := k8s.CheckWorkerAPIAddress(master.ID, address); err != nil {
			return apierrors.NewBadRequest(err.Error())
		}
	}
	return nil
}
