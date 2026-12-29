package workflows

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestReleasePleaseExcludesVideo(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "release-please-config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Packages map[string]struct {
			ExcludePaths []string `json:"exclude-paths"`
		}
	}
	if err := json.Unmarshal(data, &config); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(config.Packages["."].ExcludePaths, "tools/video") {
		t.Fatal("release-please root package does not exclude tools/video")
	}
}
