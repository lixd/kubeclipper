// Copyright 2026 KubeClipper Authors.
// Licensed under the Apache License, Version 2.0.

package fetcher

import (
	"bytes"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/compression"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/kubeclipper/kubeclipper/pkg/delivery/apis"
	"github.com/kubeclipper/kubeclipper/pkg/delivery/publisher"
	deliveryregistry "github.com/kubeclipper/kubeclipper/pkg/delivery/registry"
	"github.com/kubeclipper/kubeclipper/pkg/simple/downloader"
)

func trialCPU(t *testing.T) time.Duration {
	t.Helper()
	var r syscall.Rusage
	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &r))
	return time.Duration(r.Utime.Nano() + r.Stime.Nano())
}

type trialCodec struct {
	method compression.Compression
	media  types.MediaType
}

var trialCodecs = []trialCodec{{compression.GZip, types.OCILayer}, {compression.ZStd, types.OCILayerZStd}}

func TestFormatTrialCompression(t *testing.T) {
	if os.Getenv("KC_FORMAT_TRIALS") != "1" {
		t.Skip("set KC_FORMAT_TRIALS=1 for local CPU measurements")
	}
	srv := httptest.NewServer(registry.New())
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	f := NewOCIArtifactFetcherWithConfig(false, &deliveryregistry.Config{Registry: host, Scheme: "http"})
	for _, codec := range trialCodecs {
		ref := host + "/trial/codec:" + string(codec.method)
		var index v1.ImageIndex = empty.Index
		for _, arch := range []string{"amd64", "arm64"} {
			raw, _ := trialRoot(t, arch, "kubeclipper-agent", "kubeclipper-server")
			layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(raw)), nil
			}, tarball.WithMediaType(codec.media), tarball.WithCompression(codec.method), tarball.WithCompressedCaching)
			require.NoError(t, err)
			img, err := mutate.AppendLayers(empty.Image, layer)
			require.NoError(t, err)
			index = mutate.AppendManifests(index, mutate.IndexAddendum{Add: mutate.MediaType(img, types.OCIManifestSchema1),
				Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}}})
		}
		tag, err := name.NewTag(ref, name.Insecure)
		require.NoError(t, err)
		require.NoError(t, remote.WriteIndex(tag, mutate.IndexMediaType(index, types.OCIImageIndex), remote.WithContext(t.Context())))
		for _, arch := range []string{"amd64", "arm64"} {
			raw, files := trialRoot(t, arch, "kubeclipper-agent", "kubeclipper-server")
			img, err := crane.Pull(ref, crane.Insecure, crane.WithPlatform(&v1.Platform{OS: "linux", Architecture: arch}))
			require.NoError(t, err)
			md, err := img.Digest()
			require.NoError(t, err)
			c := apis.ResolvedComponent{Kind: "bootstrap", Name: "kubeclipper", Version: "vtest", Arch: arch,
				Transport: apis.TransportRef{Type: apis.TransportOCI, Ref: ref, Digest: md.String()}, Contents: files}
			got := measureCompression(t, f, img, c, codec, len(raw))
			require.Equal(t, digest.FromBytes(raw), got)
		}
	}
}

func TestFormatTrialReleaseCompression(t *testing.T) {
	dir := os.Getenv("KC_TRIAL_PACKAGES")
	if os.Getenv("KC_FORMAT_TRIALS") != "1" || dir == "" {
		t.Skip("set KC_FORMAT_TRIALS=1 and KC_TRIAL_PACKAGES to the bootstrap archive directory")
	}
	const version = "v2.0.13"
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			srv := httptest.NewServer(registry.New())
			defer srv.Close()
			codec := trialCodec{compression.ZStd, types.OCILayerZStd}
			host := strings.TrimPrefix(srv.URL, "http://") + "/" + string(codec.method)
			cfg := &deliveryregistry.Config{Registry: host, Scheme: "http"}
			p, err := publisher.NewOCIArtifactPublisher().Publish(publisher.PublishRequest{
				PackagePath: filepath.Join(dir, "kubeclipper-"+version+"-"+arch+".tar.gz"),
				Kind:        "bootstrap", Name: "kubeclipper", Version: version, Arch: arch,
				Registry: cfg.Registry, RegistryConfig: cfg, SourceRevision: "compression-trial",
			})
			require.NoError(t, err)
			require.Len(t, p.Contents, 3)
			img, err := crane.Pull(p.Transport.Ref, crane.Insecure, crane.WithPlatform(&v1.Platform{OS: "linux", Architecture: arch}))
			require.NoError(t, err)
			c := apis.ResolvedComponent{Kind: "bootstrap", Name: "kubeclipper", Version: version, Arch: arch, Transport: p.Transport, Contents: p.Contents}
			measureCompression(t, NewOCIArtifactFetcherWithConfig(false, cfg), img, c, codec, 0)

		})
	}
}

func measureCompression(t *testing.T, f *OCIArtifactFetcher, img v1.Image, c apis.ResolvedComponent, codec trialCodec, size int) digest.Digest {
	t.Helper()
	m, err := img.Manifest()
	require.NoError(t, err)
	require.NotEmpty(t, m.Layers)
	require.Equal(t, codec.media, m.Layers[0].MediaType)
	layer, err := img.LayerByDigest(m.Layers[0].Digest)
	require.NoError(t, err)
	reader, err := layer.Compressed()
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	local, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil })
	require.NoError(t, err)
	var output bytes.Buffer
	if size == 0 {
		body, err := local.Uncompressed()
		require.NoError(t, err)
		n, err := io.Copy(io.Discard, body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
		size = int(n)
	}
	output.Grow(size)
	cpu, start := trialCPU(t), time.Now()
	body, err := local.Uncompressed()
	require.NoError(t, err)
	_, err = io.Copy(&output, body)
	require.NoError(t, err)
	require.NoError(t, body.Close())
	decode, decodeCPU := time.Since(start), trialCPU(t)-cpu
	root := digest.FromBytes(output.Bytes())
	if c.Version == "vtest" {
		t.Logf("synthetic %s: %d bytes, decode %s", codec.method, len(data), decode)
		return root
	}
	t.Setenv(downloader.CacheDirEnv, t.TempDir())
	cpu, start = trialCPU(t), time.Now()
	result, err := f.Fetch(t.Context(), &apis.ResolvedArtifactPlan{OS: "linux", Arch: c.Arch, Components: []apis.ResolvedComponent{c}})
	require.NoError(t, err)
	t.Logf("%s %s bytes=%d decode_us=%d decode_cpu_us=%d cold_us=%d cold_cpu_us=%d", c.Arch, codec.method, len(data),
		decode.Microseconds(), decodeCPU.Microseconds(), time.Since(start).Microseconds(), (trialCPU(t) - cpu).Microseconds())
	defer func() { require.NoError(t, result.Release()) }()
	for _, file := range c.Contents {
		got, err := os.ReadFile(result.Components[0].Files[file.Name])
		require.NoError(t, err)
		require.Equal(t, file.Digest, digest.FromBytes(got).String())
	}
	return root
}
