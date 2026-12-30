package k8s

import (
	v1 "github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1"
	"github.com/kubeclipper/kubeclipper/pkg/scheme/core/v1/cri"
	"github.com/kubeclipper/kubeclipper/pkg/utils/preflight"
	"github.com/kubeclipper/kubeclipper/pkg/utils/strutil"
)

// NodeInstallDirectories lists the effective dedicated paths for the target role.
func NodeInstallDirectories(c *v1.Cluster, controlPlane bool) preflight.InstallDirectories {
	dirs := preflight.InstallDirectories{Kubernetes: K8SDefaultConfigDir, Kubelet: []string{KubeletDefaultDataDir},
		Containerd:   cri.ContainerdDataRootDir(c.ContainerRuntime.DataRootDir),
		RuntimeRoots: []string{"/etc/containerd", "/var/lib/containerd", "/run/containerd"},
		CleanupRoots: []string{CniDefaultConfigDir, DockershimDefaultDataDir, "/var/lib/cni", "/var/lib/calico", ManifestDir}}
	if c.Kubelet.RootDir != "" && c.Kubelet.RootDir != KubeletDefaultDataDir {
		dirs.Kubelet = append(dirs.Kubelet, c.Kubelet.RootDir)
	}
	if controlPlane {
		dirs.Etcd = strutil.StringDefaultIfEmpty(EtcdDefaultDataDir, c.Etcd.DataDir)
	}
	return dirs
}
