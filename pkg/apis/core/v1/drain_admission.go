package v1

import (
	"context"
	"fmt"
	"net/netip"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
)

func (h *handler) checkDrainNodeNames(ctx context.Context, c *corev1.Cluster, targets []component.Node, nodeAddresses map[string]string) error {
	if !c.Kubelet.IPAsName {
		return nil
	}

	targetIDs := sets.New[string]()
	targetNames := make(map[netip.Addr]string, len(targets))
	for _, n := range targets {
		if targetIDs.Has(n.ID) {
			return apierrors.NewBadRequest(fmt.Sprintf("duplicate drain target %q", n.ID))
		}
		ip, err := netip.ParseAddr(n.NodeIPv4)
		if err != nil || !ip.Is4() {
			return apierrors.NewBadRequest(fmt.Sprintf("drain target %q requires a valid node IPv4 address for IPAsName", n.ID))
		}
		if other, ok := targetNames[ip]; ok {
			return apierrors.NewBadRequest(fmt.Sprintf("drain targets %q and %q share node IPv4 address %s", other, n.ID, ip))
		}
		targetIDs.Insert(n.ID)
		targetNames[ip] = n.ID
	}

	for _, members := range []corev1.WorkerNodeList{c.Masters, c.Workers} {
		for _, ref := range members {
			if targetIDs.Has(ref.ID) {
				continue
			}
			node, err := h.clusterOperator.GetNodeEx(ctx, ref.ID, "0")
			if err != nil {
				return fmt.Errorf("read retained node %q: %w", ref.ID, err)
			}
			nodeAddresses[ref.ID] = node.Status.NodeIpv4DefaultIP
			ip, err := netip.ParseAddr(node.Status.NodeIpv4DefaultIP)
			if err != nil || !ip.Is4() {
				return apierrors.NewBadRequest(fmt.Sprintf("retained node %q requires a valid node IPv4 address for IPAsName", ref.ID))
			}
			if target, ok := targetNames[ip]; ok {
				return apierrors.NewBadRequest(fmt.Sprintf("drain target %q shares node IPv4 address %s with retained node %q", target, ip, ref.ID))
			}
		}
	}
	return nil
}
