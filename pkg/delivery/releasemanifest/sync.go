/*
 * Copyright 2026 KubeClipper Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */

package releasemanifest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"

	deliveryindexer "github.com/kubeclipper/kubeclipper/pkg/delivery/indexer"
	registryconfig "github.com/kubeclipper/kubeclipper/pkg/delivery/registry"
)

type SyncOptions struct {
	Registry      string
	Arch          string
	Config        *registryconfig.Config
	Out           io.Writer
	SourceOptions []crane.Option
	Bundle        *Bundle
}

type SyncResult struct {
	Copied  int
	Skipped int
}

type artifactGroup struct {
	Source    string
	Target    string
	Artifacts []Artifact
}

//nolint:gocyclo // Sync is the transaction boundary for source and target validation.
func Sync(ctx context.Context, manifest *Manifest, options *SyncOptions) (SyncResult, error) {
	var result SyncResult
	if manifest == nil {
		return result, fmt.Errorf("release manifest is required")
	}
	if options == nil {
		return result, fmt.Errorf("sync options are required")
	}
	if err := manifest.Validate(); err != nil {
		return result, err
	}
	if err := manifest.checkLock(); err != nil {
		return result, err
	}
	options.Registry = strings.TrimRight(strings.TrimSpace(options.Registry), "/")
	if options.Registry == "" {
		return result, fmt.Errorf("target Registry is required")
	}
	if options.Arch == "" {
		options.Arch = ArchAll
	}
	if options.Arch != ArchAll && options.Arch != ArchAMD64 && options.Arch != ArchARM64 {
		return result, fmt.Errorf("architecture must be amd64, arm64, or all")
	}
	if options.Config == nil {
		return result, fmt.Errorf("target Registry config is required")
	}
	if err := options.Config.ValidateRegistry(options.Registry); err != nil {
		return result, err
	}
	destinationOptions, err := options.Config.CraneOptions(ctx)
	if err != nil {
		return result, err
	}
	sourceOptions := options.SourceOptions
	if len(sourceOptions) == 0 {
		sourceOptions = []crane.Option{crane.WithContext(ctx), crane.WithAuth(authn.Anonymous)}
	}

	groups := groupArtifacts(manifest.Artifacts)
	// Resolve the complete locked selection before the first destination write.
	// Retain the immutable descriptors so validation and copying share one read.
	pinned := make(map[string]*artifactSource)
	if manifest.Locked() {
		for _, g := range groups {
			if len(selectedArtifacts(g.Artifacts, options.Arch)) == 0 {
				return result, fmt.Errorf("%s missing requested platform linux/%s", g.Target, options.Arch)
			}
			root, err := manifest.readSource(g, options.Arch, sourceOptions, options.Bundle)
			if err != nil {
				return result, fmt.Errorf("validate source %s: %w", g.Source, err)
			}
			pinned[g.Target] = root
		}
	}
	for _, group := range groups {
		selected := selectedArtifacts(group.Artifacts, options.Arch)
		if len(selected) == 0 {
			continue
		}
		destination := options.Registry + "/" + group.Target
		var expected string
		var content any
		source := pinned[group.Target]
		if source == nil {
			source, err = manifest.readSource(group, options.Arch, sourceOptions, options.Bundle)
		}
		if err == nil {
			expected, content, err = validateSource(source, selected, options.Arch)
		}
		if err != nil {
			return result, fmt.Errorf("validate source %s: %w", group.Source, err)
		}
		actual, exists, err := destinationDigest(destination, destinationOptions)
		if err != nil {
			return result, fmt.Errorf("inspect target %s: %w", destination, err)
		}
		if exists {
			if actual != expected {
				if options.Arch == ArchAll || len(selected[0].Platforms) == 0 {
					return result, tagConflict(destination, options.Arch, expected, actual)
				}
				root, readErr := byDigest(destination, actual, destinationOptions)
				if readErr != nil {
					return result, fmt.Errorf("inspect target %s@%s: %w", destination, actual, readErr)
				}
				if err = manifest.locked(group.Target).verify(root, options.Arch); err != nil {
					return result, fmt.Errorf("target tag conflict: %w", err)
				}
				platform := "linux/" + options.Arch
				if root.index == nil {
					return result, tagConflict(destination, platform, expected, actual)
				}
				child, selectErr := platformDescriptor(root.index, platform)
				if selectErr != nil {
					return result, fmt.Errorf("%w: %w", tagConflict(destination, platform, expected, actual), selectErr)
				}
				if child.Digest.String() != expected {
					return result, tagConflict(destination, platform, expected, child.Digest.String())
				}
			}

			result.Skipped++
			writeStatus(options.Out, "skip", destination, expected)
			continue
		}
		if err = writeContent(destination, content, destinationOptions); err != nil {
			return result, fmt.Errorf("copy %s to %s: %w", group.Source, destination, err)
		}
		actual, exists, err = destinationDigest(destination, destinationOptions)
		if err != nil || !exists {
			return result, fmt.Errorf("verify target %s after copy: %w", destination, err)
		}
		if actual != expected {
			return result, fmt.Errorf("target digest mismatch after copy: %s expected=%s actual=%s", destination, expected, actual)
		}
		result.Copied++
		writeStatus(options.Out, "copy", destination, expected)
	}
	return result, nil
}

func tagConflict(ref, platform, expected, actual string) error {
	return fmt.Errorf("target tag conflict: %s platform=%s expected=%s actual=%s; use a new registry prefix or import all into an empty target", ref, platform, expected, actual)
}

func byDigest(ref, digest string, opts []crane.Option) (*artifactSource, error) {
	parsed, err := name.ParseReference(ref, crane.GetOptions(opts...).Name...)
	if err != nil {
		return nil, err
	}
	return remoteSource(parsed.Context().Digest(digest).Name(), opts)
}

func groupArtifacts(artifacts []Artifact) []artifactGroup {
	groups := make(map[string]*artifactGroup)
	for i := range artifacts {
		artifact := &artifacts[i]
		key := artifact.Source + "\x00" + artifact.Target
		group := groups[key]
		if group == nil {
			group = &artifactGroup{Source: artifact.Source, Target: artifact.Target}
			groups[key] = group
		}
		group.Artifacts = append(group.Artifacts, *artifact)
	}
	result := make([]artifactGroup, 0, len(groups))
	for _, group := range groups {
		result = append(result, *group)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Target < result[j].Target })
	return result
}

func selectedArtifacts(artifacts []Artifact, arch string) []Artifact {
	if arch == ArchAll {
		return artifacts
	}
	platform := "linux/" + arch
	result := make([]Artifact, 0, len(artifacts))
	for i := range artifacts {
		artifact := &artifacts[i]
		if len(artifact.Platforms) == 0 || containsString(artifact.Platforms, platform) {
			result = append(result, *artifact)
		}
	}
	return result
}

//nolint:gocyclo // OCI indexes and manifests require distinct digest and provenance paths.
func validateSource(descriptor *artifactSource, artifacts []Artifact, arch string) (digest string, content any, err error) {
	isIndex := descriptor.MediaType == types.OCIImageIndex || descriptor.MediaType == types.DockerManifestList
	if arch == ArchAll || len(artifacts[0].Platforms) == 0 {
		if artifacts[0].Type != ArtifactTypeRuntime && artifacts[0].Digest != "" && descriptor.Digest.String() != artifacts[0].Digest {
			return "", nil, fmt.Errorf("digest mismatch: manifest=%s source=%s", artifacts[0].Digest, descriptor.Digest)
		}
		if artifacts[0].Type == ArtifactTypeRuntime {
			if validationErr := validateRuntimeDigests(descriptor, artifacts); validationErr != nil {
				return "", nil, validationErr
			}
		}
		if artifacts[0].Type == ArtifactTypePackage {
			if validationErr := validatePackageProvenance(descriptor, &artifacts[0]); validationErr != nil {
				return "", nil, validationErr
			}
		}
		if isIndex {
			index, indexErr := descriptor.ImageIndex()
			return descriptor.Digest.String(), index, indexErr
		}
		image, imageErr := descriptor.Image()
		return descriptor.Digest.String(), image, imageErr
	}

	platform := "linux/" + arch
	if !isIndex {
		if artifacts[0].Digest != "" && descriptor.Digest.String() != artifacts[0].Digest {
			return "", nil, fmt.Errorf("digest mismatch: manifest=%s source=%s", artifacts[0].Digest, descriptor.Digest)
		}
		image, imageErr := descriptor.Image()
		if imageErr == nil && artifacts[0].Type == ArtifactTypePackage {
			imageErr = validateImageIdentity(image, &artifacts[0], platform)
		} else if imageErr == nil && artifacts[0].Type == ArtifactTypeRuntime && artifacts[0].Digest == "" {
			imageErr = validateImagePlatform(image, &artifacts[0], platform)
		}
		return descriptor.Digest.String(), image, imageErr
	}
	index, err := descriptor.ImageIndex()
	if err != nil {
		return "", nil, err
	}
	child, err := platformDescriptor(index, platform)
	if err != nil {
		return "", nil, err
	}
	if artifacts[0].Type == ArtifactTypeRuntime && artifacts[0].Digest != "" && child.Digest.String() != artifacts[0].Digest {
		return "", nil, fmt.Errorf("platform %s digest mismatch: manifest=%s source=%s", platform, artifacts[0].Digest, child.Digest)
	}
	image, err := index.Image(child.Digest)
	if err != nil {
		return "", nil, err
	}
	if artifacts[0].Type == ArtifactTypeRuntime && artifacts[0].Digest == "" {
		if err := validateImagePlatform(image, &artifacts[0], platform); err != nil {
			return "", nil, err
		}
	}
	if artifacts[0].Type == ArtifactTypePackage {
		if artifacts[0].Digest != "" && descriptor.Digest.String() != artifacts[0].Digest {
			return "", nil, fmt.Errorf("index digest mismatch: manifest=%s source=%s", artifacts[0].Digest, descriptor.Digest)
		}
		if err := validateImageIdentity(image, &artifacts[0], platform); err != nil {
			return "", nil, err
		}
	}
	return child.Digest.String(), image, nil
}

func validateRuntimeDigests(descriptor *artifactSource, artifacts []Artifact) error {
	if descriptor.MediaType != types.OCIImageIndex && descriptor.MediaType != types.DockerManifestList {
		if len(artifacts) != 1 || (artifacts[0].Digest != "" && descriptor.Digest.String() != artifacts[0].Digest) {
			return fmt.Errorf("runtime image digest mismatch")
		}
		if artifacts[0].Digest == "" {
			image, err := descriptor.Image()
			if err != nil {
				return err
			}
			return validateImagePlatform(image, &artifacts[0], artifacts[0].Platforms[0])
		}
		return nil
	}
	index, err := descriptor.ImageIndex()
	if err != nil {
		return err
	}
	for i := range artifacts {
		artifact := &artifacts[i]
		child, err := platformDescriptor(index, artifact.Platforms[0])
		if err != nil {
			return err
		}
		if artifact.Digest != "" && child.Digest.String() != artifact.Digest {
			return fmt.Errorf("platform %s digest mismatch: manifest=%s source=%s", artifact.Platforms[0], artifact.Digest, child.Digest)
		}
		if artifact.Digest == "" {
			image, err := index.Image(child.Digest)
			if err != nil {
				return err
			}
			if err := validateImagePlatform(image, artifact, artifact.Platforms[0]); err != nil {
				return err
			}
		}
	}
	return nil
}

func validatePackageProvenance(descriptor *artifactSource, artifact *Artifact) error {
	if descriptor.MediaType != types.OCIImageIndex && descriptor.MediaType != types.DockerManifestList {
		if len(artifact.Platforms) != 1 {
			return fmt.Errorf("source package image does not contain all requested platforms")
		}
		image, err := descriptor.Image()
		if err != nil {
			return err
		}
		return validateImageIdentity(image, artifact, artifact.Platforms[0])
	}
	index, err := descriptor.ImageIndex()
	if err != nil {
		return err
	}
	for _, platform := range artifact.Platforms {
		child, err := platformDescriptor(index, platform)
		if err != nil {
			return err
		}
		image, err := index.Image(child.Digest)
		if err != nil {
			return err
		}
		if err := validateImageIdentity(image, artifact, platform); err != nil {
			return err
		}
	}
	return nil
}

func validateImageIdentity(image v1.Image, artifact *Artifact, platform string) error {
	config, err := image.ConfigFile()
	if err != nil {
		return fmt.Errorf("read package identity for %s: %w", platform, err)
	}
	labels := config.Config.Labels
	if artifact.SourceRevision != "" && labels["org.opencontainers.image.revision"] != artifact.SourceRevision {
		return fmt.Errorf("package sourceRevision mismatch for %s: expected=%s actual=%s",
			platform, artifact.SourceRevision, labels["org.opencontainers.image.revision"])
	}
	if artifact.Digest == "" {
		if labels["org.opencontainers.image.version"] != artifact.Component.Version ||
			labels["org.opencontainers.image.title"] != artifact.Component.Kind+"/"+artifact.Component.Name {
			return fmt.Errorf("package identity mismatch for %s: expected %s/%s:%s", platform,
				artifact.Component.Kind, artifact.Component.Name, artifact.Component.Version)
		}
		return validateImagePlatform(image, artifact, platform)
	}
	return nil
}

func validateImagePlatform(image v1.Image, artifact *Artifact, platform string) error {
	config, err := image.ConfigFile()
	if err != nil {
		return err
	}
	actual := config.OS + "/" + config.Architecture
	if artifact.Type == ArtifactTypePackage && config.Architecture == "" {
		manifest, err := deliveryindexer.ReadPackageManifest(image)
		if err != nil {
			return err
		}
		actual = manifest.Platform.OS + "/" + manifest.Platform.Arch
	}
	if actual != platform {
		return fmt.Errorf("source platform mismatch: expected=%s actual=%s", platform, actual)
	}
	return nil
}

func platformDescriptor(index v1.ImageIndex, platform string) (v1.Descriptor, error) {
	manifest, err := index.IndexManifest()
	if err != nil {
		return v1.Descriptor{}, err
	}
	parts := strings.Split(platform, "/")
	var match *v1.Descriptor
	for i := range manifest.Manifests {
		descriptor := &manifest.Manifests[i]
		if descriptor.Platform != nil && descriptor.Platform.OS == parts[0] && descriptor.Platform.Architecture == parts[1] {
			variant := descriptor.Platform.Variant
			if len(parts) == 3 && variant != parts[2] {
				continue
			}
			if len(parts) == 2 && variant != "" && !(parts[1] == "arm64" && variant == "v8") && !(parts[1] == "amd64" && variant == "v1") {
				continue
			}
			if match != nil {
				return v1.Descriptor{}, fmt.Errorf("duplicate platform %s: %s and %s", platform, match.Digest, descriptor.Digest)
			}
			match = descriptor
		}
	}
	if match != nil {
		return *match, nil
	}
	return v1.Descriptor{}, fmt.Errorf("source index does not contain platform %s", platform)
}

func destinationDigest(reference string, options []crane.Option) (digest string, exists bool, err error) {
	descriptor, err := crane.Head(reference, options...)
	if err == nil {
		return descriptor.Digest.String(), true, nil
	}
	var transportError *transport.Error
	if errors.As(err, &transportError) && transportError.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	return "", false, err
}

func writeContent(reference string, content any, options []crane.Option) error {
	parsed := crane.GetOptions(options...)
	// Air-gapped mirrors must include foreign layers rather than depend on their external URLs.
	parsed.Remote = append(parsed.Remote, remote.WithNondistributable)
	target, err := name.ParseReference(reference, parsed.Name...)
	if err != nil {
		return err
	}
	switch typed := content.(type) {
	case v1.ImageIndex:
		return remote.WriteIndex(target, typed, parsed.Remote...)
	case v1.Image:
		return remote.Write(target, typed, parsed.Remote...)
	default:
		return fmt.Errorf("unsupported source content %T", content)
	}
}

func containsString(values []string, value string) bool {
	return slices.Contains(values, value)
}

func writeStatus(out io.Writer, status, reference, digest string) {
	if out != nil {
		_, _ = fmt.Fprintf(out, "%s: %s@%s\n", status, reference, digest)
	}
}
