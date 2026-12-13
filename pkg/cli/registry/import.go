/*
 *
 *  * Copyright 2024 KubeClipper Authors.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *     http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

package registry

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/spf13/cobra"

	"github.com/kubeclipper/kubeclipper/cmd/kcctl/app/options"
	"github.com/kubeclipper/kubeclipper/pkg/cli/utils"
	deliveryregistry "github.com/kubeclipper/kubeclipper/pkg/delivery/registry"
	"github.com/kubeclipper/kubeclipper/pkg/delivery/releasemanifest"
)

const importLongDescription = `
 Import release artifacts into a target registry, verifying digests and refusing
 to overwrite a tag with different content. The default source is the embedded
 release inventory. Use --manifest to select another online release or --bundle
 to import an offline archive created by 'kcctl registry export'.

 This is the supported way to mirror official KubeClipper releases into an
 internal or air-gapped registry for use with 'kcctl deploy --package-registry'.`

const importExample = `
  # Mirror a release into a private registry
  kcctl registry import --manifest release-manifest.yaml --target harbor.internal/kubeclipper

  # Mirror with credentials on both sides and a single architecture
  kcctl registry import --manifest release-manifest.yaml --target harbor.internal/kubeclipper \
    --target-username robot --target-password-file /tmp/harbor.pw \
    --source-username user --source-password token --arch amd64

  # Export a release, then import its offline archive
  kcctl registry export --output ./offline && \
    kcctl registry import --bundle ./offline/kubeclipper-offline-vX.Y.Z.tar.gz --target registry.internal/kubeclipper

  # Show what would be copied without touching any registry
  kcctl registry import --manifest release-manifest.yaml --target harbor.internal/kubeclipper --dry-run`

type ImportOptions struct {
	lockPath string
	options.IOStreams

	BundlePath      string
	ManifestPath    string
	PackageRegistry string
	Target          string
	Arch            string
	DryRun          bool
	TargetFiles     deliveryregistry.FileOptions
	SourceUser      string
	SourcePassword  string
}

func NewCmdRegistryImport(o *RegistryOptions) *cobra.Command {
	opts := &ImportOptions{IOStreams: o.IOStreams}
	cmd := &cobra.Command{
		Use:     "import [--manifest <release-manifest.yaml> | --bundle <release.tar.gz>] --target <registry> [flags]",
		Short:   "import release artifacts from online registries or an offline bundle",
		Long:    importLongDescription,
		Example: importExample,
		Args:    cobra.NoArgs,
		Run: func(cmd *cobra.Command, args []string) {
			utils.CheckErr(opts.ValidateArgs())
			utils.CheckErr(opts.Run(cmd))
		},
	}

	cmd.Flags().StringVar(&opts.lockPath, "release-lock", "", "Trusted local release-lock.yaml (required for locked offline releases)")
	cmd.Flags().StringVar(&opts.ManifestPath, "manifest", "", "release manifest file overriding the embedded release inventory")
	cmd.Flags().StringVar(&opts.PackageRegistry, "package-registry", "", "source registry prefix overriding KCZONE and manifest locations")
	cmd.Flags().StringVar(&opts.BundlePath, "bundle", "", "offline OCI release bundle exported by kcctl registry export.")
	cmd.Flags().StringVar(&opts.Target, "target", "", "target registry prefix, e.g. harbor.internal/kubeclipper. Required.")
	cmd.Flags().StringVar(&opts.Arch, "arch", "all", "architecture to import: amd64, arm64 or all")
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", false, "print the copy plan without contacting registries")
	cmd.Flags().StringVar(&opts.TargetFiles.Scheme, "target-scheme", "https", "target registry transport scheme: https or http")
	cmd.Flags().StringVar(&opts.TargetFiles.Username, "target-username", "", "target registry username or robot account")
	cmd.Flags().StringVar(&opts.TargetFiles.PasswordFile, "target-password-file", "", "file containing the target registry password or token")
	cmd.Flags().StringVar(&opts.TargetFiles.CAFile, "target-ca-file", "", "PEM CA file used to verify the target registry")
	cmd.Flags().BoolVar(&opts.TargetFiles.SkipTLSVerify, "target-skip-tls-verify", false, "skip target TLS verification (not recommended)")
	cmd.Flags().StringVar(&opts.SourceUser, "source-username", "", "source registry username (default: anonymous)")
	cmd.Flags().StringVar(&opts.SourcePassword, "source-password", "", "source registry password or token")

	utils.CheckErr(cmd.MarkFlagRequired("target"))
	return cmd
}

func (o *ImportOptions) ValidateArgs() error {
	if o.ManifestPath != "" && o.BundlePath != "" {
		return fmt.Errorf("--manifest and --bundle are mutually exclusive")
	}
	if o.BundlePath != "" && (o.SourceUser != "" || o.SourcePassword != "" || o.PackageRegistry != "") {
		return fmt.Errorf("source registry options cannot be used with --bundle")
	}
	if o.Target == "" {
		return fmt.Errorf("--target is required")
	}
	switch o.Arch {
	case "amd64", "arm64", "all":
	default:
		return fmt.Errorf("--arch must be amd64, arm64 or all")
	}
	source := o.ManifestPath
	if o.BundlePath != "" {
		source = o.BundlePath
	}
	if source == "" {
		return nil
	}
	if _, err := os.Stat(source); err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	return nil
}

func (o *ImportOptions) Run(_ *cobra.Command) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var manifest *releasemanifest.Manifest
	var bundle *releasemanifest.Bundle
	var err error
	if o.BundlePath != "" {
		bundle, err = releasemanifest.OpenBundleWithLock(ctx, o.BundlePath, o.lockPath)
		if err != nil {
			return err
		}
		defer bundle.Close()
		manifest = bundle.Manifest
		if manifest == nil {
			return fmt.Errorf("a release bundle is required for import; the Registry bootstrap bundle is only for registry deploy")
		}
	} else {
		manifest, err = releasemanifest.Load(o.ManifestPath)
		if err != nil {
			return err
		}
		manifest, err = manifest.WithRegistry(o.PackageRegistry)
		if err != nil {
			return err
		}
		if err = manifest.LoadLock(ctx, o.lockPath, releasemanifest.Downloader{}, o.PackageRegistry == "" && o.ManifestPath == ""); err != nil {
			return err
		}
	}
	if o.DryRun {
		printImportPlan(o.Out, manifest, o.Target, o.Arch)
		return nil
	}

	targetConfig, err := o.resolveTargetConfig()
	if err != nil {
		return err
	}
	sourceOptions, err := o.sourceCraneOptions(ctx)
	if err != nil {
		return err
	}

	result, err := releasemanifest.Sync(ctx, manifest, &releasemanifest.SyncOptions{
		Registry:      o.Target,
		Arch:          o.Arch,
		Config:        targetConfig,
		Out:           o.Out,
		SourceOptions: sourceOptions,
		Bundle:        bundle,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(o.Out, "import complete: %d copied, %d skipped (already present with matching digest)\n",
		result.Copied, result.Skipped)
	return nil
}

func (o *ImportOptions) resolveTargetConfig() (*deliveryregistry.Config, error) {
	if o.TargetFiles.Specified() {
		return o.TargetFiles.Resolve(o.Target)
	}
	return deliveryregistry.Resolve(o.Target)
}

func (o *ImportOptions) sourceCraneOptions(ctx context.Context) ([]crane.Option, error) {
	return sourceRegistryOptions(ctx, o.SourceUser, o.SourcePassword)
}

func sourceRegistryOptions(ctx context.Context, username, password string) ([]crane.Option, error) {
	if (username == "") != (password == "") {
		return nil, fmt.Errorf("--source-username and --source-password must be specified together")
	}
	opts := []crane.Option{crane.WithContext(ctx), crane.WithAuth(authn.Anonymous)}
	if username != "" {
		opts = []crane.Option{crane.WithContext(ctx),
			crane.WithAuth(&authn.Basic{Username: username, Password: password})}
	}
	return opts, nil
}

func printImportPlan(out io.Writer, manifest *releasemanifest.Manifest, target, arch string) {
	for _, artifact := range manifest.Artifacts {
		if arch != "all" && !artifactSupportsArch(artifact, arch) {
			continue
		}
		fmt.Fprintf(out, "would copy %s -> %s/%s\n", artifact.Source, target, artifact.Target)
	}
}

func artifactSupportsArch(artifact releasemanifest.Artifact, arch string) bool {
	if len(artifact.Platforms) == 0 {
		return true
	}
	for _, platform := range artifact.Platforms {
		if platform == "linux/"+arch {
			return true
		}
	}
	return false
}
