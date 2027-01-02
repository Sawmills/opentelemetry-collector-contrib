// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package buildscripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestOCBAddReplacesPreservesRelativePaths(t *testing.T) {
	t.Parallel()

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}

	scriptPath := filepath.Join(repoRoot, "internal", "buildscripts", "ocb-add-replaces.sh")

	tempRepo := t.TempDir()
	mustMkdirAll(t, filepath.Join(tempRepo, "cmd", "demo"))
	mustMkdirAll(t, filepath.Join(tempRepo, "cmd", "telemetrygen"))
	mustMkdirAll(t, filepath.Join(tempRepo, "exporter", "loadbalancingexporter"))
	mustMkdirAll(t, filepath.Join(tempRepo, "receiver", "simpleprometheusreceiver", "examples", "federation", "prom-counter"))
	mustMkdirAll(t, filepath.Join(tempRepo, "internal", "common"))
	mustMkdirAll(t, filepath.Join(tempRepo, "internal", "aws", "xray", "testdata", "sampleapp"))
	mustMkdirAll(t, filepath.Join(tempRepo, "sawmills-helper"))

	mustWriteFile(t, filepath.Join(tempRepo, "cmd", "demo", "builder-config.yaml"), "dist:\n  name: demo\n")
	mustWriteFile(t, filepath.Join(tempRepo, "go.mod"), strings.Join([]string{
		"module github.com/open-telemetry/opentelemetry-collector-contrib",
		"",
		"go 1.24.0",
		"",
		"replace github.com/example/conflicting => github.com/example/conflicting v1.2.3",
		"replace github.com/example/conflicting-fork => github.com/example/fork-one v1.2.3",
		"",
	}, "\n"))
	mustWriteFile(t, filepath.Join(tempRepo, "cmd", "telemetrygen", "go.mod"), strings.Join([]string{
		"module github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen",
		"",
		"go 1.24.0",
		"",
		"replace github.com/example/conflicting => github.com/example/conflicting v1.2.4",
		"replace github.com/example/conflicting-fork => github.com/example/fork-two v1.2.3",
		"",
	}, "\n"))
	mustWriteFile(t, filepath.Join(tempRepo, "receiver", "simpleprometheusreceiver", "examples", "federation", "prom-counter", "go.mod"), "module github.com/open-telemetry/opentelemetry-collector-contrib/receiver/simpleprometheusreceiver/examples/federation/prom-counter\n\ngo 1.24.0\n")
	mustWriteFile(t, filepath.Join(tempRepo, "internal", "aws", "xray", "testdata", "sampleapp", "go.mod"), "module github.com/open-telemetry/opentelemetry-collector-contrib/internal/aws/xray/testdata/sampleapp\n\ngo 1.24.0\n")
	mustWriteFile(t, filepath.Join(tempRepo, "exporter", "loadbalancingexporter", "go.mod"), strings.Join([]string{
		"module github.com/open-telemetry/opentelemetry-collector-contrib/exporter/loadbalancingexporter",
		"",
		"go 1.24.0",
		"",
		"replace (",
		"\tgithub.com/open-telemetry/opentelemetry-collector-contrib/internal/common => ../../internal/common",
		"\tgithub.com/Sawmills/versioned-helper v1.2.3 => ../../sawmills-helper",
		"\tgithub.com/example/thirdparty => ../../sawmills-helper",
		"\tgithub.com/example/remote => github.com/Sawmills/remote",
		"\tgithub.com/example/versioned => github.com/example/versioned v1.2.3",
		"\tgithub.com/example/pinned-old v0.20.5 => github.com/example/pinned-old v0.20.6",
		"\tgithub.com/hamba/avro/v2 => github.com/iskorotkov/avro/v2 v2.33.0",
		"\tgithub.com/Sawmills/helper => ../../sawmills-helper",
		")",
		"",
	}, "\n"))

	bashPath, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not available")
	}

	cmd := exec.Command(bashPath, scriptPath, "demo")
	cmd.Dir = tempRepo
	cmd.Env = append(os.Environ(), "LC_ALL=C.UTF-8")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("script failed: %v\n%s", err, output)
	}

	builderConfig, err := os.ReadFile(filepath.Join(tempRepo, "cmd", "demo", "builder-config-replaced.yaml"))
	if err != nil {
		t.Fatalf("read builder config: %v", err)
	}

	content := strings.ReplaceAll(string(builderConfig), "\\", "/")
	assertContains(t, content, "github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen => ../telemetrygen")
	assertContains(t, content, "github.com/open-telemetry/opentelemetry-collector-contrib/internal/common => ../../internal/common")
	assertContains(t, content, "github.com/Sawmills/helper => ../../sawmills-helper")
	assertContains(t, content, "github.com/Sawmills/versioned-helper => ../../sawmills-helper")
	assertContains(t, content, "github.com/example/remote => github.com/Sawmills/remote")
	assertContains(t, content, "github.com/example/versioned => github.com/example/versioned v1.2.3")
	// A replace for one version must not pin every other version of the module.
	assertContains(t, content, "github.com/example/pinned-old v0.20.5 => github.com/example/pinned-old v0.20.6")
	assertContains(t, content, "github.com/hamba/avro/v2 => github.com/iskorotkov/avro/v2 v2.33.0")
	assertNotContains(t, content, "github.com/example/thirdparty => ../../sawmills-helper")
	assertNotContains(t, content, "github.com/example/conflicting =>")
	assertNotContains(t, content, "github.com/example/conflicting-fork =>")
	assertNotContains(t, content, "github.com/Sawmills/versioned-helper v1.2.3 => ../../sawmills-helper")
	assertNotContains(t, content, "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/simpleprometheusreceiver/examples/federation/prom-counter => ../../receiver/simpleprometheusreceiver/examples/federation/prom-counter")
	assertNotContains(t, content, "github.com/open-telemetry/opentelemetry-collector-contrib/internal/aws/xray/testdata/sampleapp => ../../internal/aws/xray/testdata/sampleapp")
}

func mustMkdirAll(t *testing.T, path string) {
	t.Helper()

	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func assertContains(t *testing.T, content, want string) {
	t.Helper()

	if !strings.Contains(content, want) {
		t.Fatalf("missing %q in output:\n%s", want, content)
	}
}

func assertNotContains(t *testing.T, content, want string) {
	t.Helper()

	if strings.Contains(content, want) {
		t.Fatalf("unexpected %q in output:\n%s", want, content)
	}
}
