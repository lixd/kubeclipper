//go:build !linux

package k8s

import (
	"context"
	"errors"

	"github.com/kubeclipper/kubeclipper/pkg/component"
)

func (stepper *Recovery) installRecovery(ctx context.Context, opts component.Options) error {
	if err := ctx.Err(); err != nil || opts.DryRun {
		return err
	}
	return errors.New("etcd recovery is supported only on Linux")
}
