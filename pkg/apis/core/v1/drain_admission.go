package v1

import (
	"fmt"
	"net/netip"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/kubeclipper/kubeclipper/pkg/component"
	corev1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
)

func checkDrainNodeNames(c *corev1.Cluster, targets []component.Node) error {
	if !c.Kubelet.IPAsName {
		return nil
	}

	for _, n := range targets {
		ip, err := netip.ParseAddr(n.NodeIPv4)
		if err != nil || !ip.Is4() {
			return apierrors.NewBadRequest(fmt.Sprintf("drain target %q requires a valid node IPv4 address for IPAsName", n.ID))
		}
	}
	return nil
}
