package workflows

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

func TestReleaseSyft(t *testing.T) {
	for _, name := range []string{"auto-rc.yml", "release-please.yml"} {
		job := readWorkflow(t, name).Jobs["binaries"]
		if !strings.HasPrefix(job.Uses, "rknightion/.github/.github/workflows/binaries.yml@") || job.With["pre-cmd"] != "bash .github/scripts/install-syft.sh" {
			t.Errorf("%s: expected shared binaries job with verified Syft installer, got %q with %q", name, job.Uses, job.With["pre-cmd"])
		}
		if job.With["goreleaser-args"] != "release --clean --skip=docker" {
			t.Errorf("%s: unexpected GoReleaser arguments: %q", name, job.With["goreleaser-args"])
		}
	}
	data, err := os.ReadFile("../../.goreleaser.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		SBOMs []struct {
			// GoReleaser spells artefacts with an i, including in the YAML key.
			Target string `yaml:"art\x69facts"`
		}
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	for _, sbom := range cfg.SBOMs {
		if sbom.Target == "archive" {
			return
		}
	}
	t.Error("GoReleaser must generate archive SBOMs")
}

func TestSyftInstaller(t *testing.T) {
	const digest = "0d6be741479eddd2c8644a288990c04f3df0d609bbc1599a005532a9dff63509"
	script, err := os.ReadFile("../../.github/scripts/install-syft.sh")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write("syft", "#!/bin/sh\necho fixture\n")
	tar := exec.Command("tar", "-czf", "fixture.tar.gz", "syft")
	tar.Dir = dir
	if out, err := tar.CombinedOutput(); err != nil {
		t.Fatalf("tar: %v: %s", err, out)
	}
	if err := os.Remove(filepath.Join(dir, "syft")); err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(filepath.Join(dir, "fixture.tar.gz"))
	if err != nil {
		t.Fatal(err)
	}
	write("curl", `#!/bin/bash
[[ ${!#} == https://github.com/anchore/syft/releases/download/v1.42.3/syft_1.42.3_linux_amd64.tar.gz ]] || exit 1
cat "$HOME/fixture.tar.gz"
`)
	// Substitute only the trusted digest for the success case. The unmodified
	// installer must reject the very same well-formed archive.
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			tmp := t.TempDir()
			path := filepath.Join(tmp, "path")
			source := string(script)
			if valid {
				source = strings.Replace(source, digest, fmt.Sprintf("%x", sha256.Sum256(archive)), 1)
			}
			write("install.sh", source)
			cmd := exec.Command("bash", "install.sh")
			cmd.Dir = dir
			cmd.Env = []string{"HOME=" + dir, "PATH=" + dir + ":/usr/bin:/bin", "RUNNER_TEMP=" + tmp, "GITHUB_PATH=" + path}
			out, err := cmd.CombinedOutput()
			bin, readErr := os.ReadFile(path)
			if !valid {
				if err == nil || len(bin) != 0 {
					t.Fatalf("unverified download: err=%v PATH=%q output=%s", err, bin, out)
				}
				return
			}
			if err != nil || readErr != nil {
				t.Fatalf("installer: %v, GITHUB_PATH: %v, output: %s", err, readErr, out)
			}
			probe := exec.Command(filepath.Join(strings.TrimSpace(string(bin)), "syft"), "version")
			if out, err := probe.Output(); err != nil || string(out) != "fixture\n" {
				t.Fatalf("installed Syft: %v: %s", err, out)
			}
		})
	}
}
