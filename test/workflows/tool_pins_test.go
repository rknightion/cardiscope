package workflows

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGateToolPins(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "justfile"))
	if err != nil {
		t.Fatal(err)
	}
	pins, install, ok := strings.Cut(string(data), "\n_tools: _biome_tool\n")
	if !ok {
		t.Fatal("missing gate tool recipe")
	}
	install, _, _ = strings.Cut(install, "\n\n")

	for _, tool := range []struct {
		name    string
		pin     string
		pkg     string
		readers []string
	}{
		{"golangci-lint", "golangci_lint", "github.com/golangci/golangci-lint/v2/cmd/golangci-lint", []string{"fmt", "fmt --diff", "run"}},
		{"govulncheck", "govulncheck", "golang.org/x/vuln/cmd/govulncheck", []string{"./..."}},
	} {
		location := "{{ " + tool.pin + "_dir }}"
		bin := "'" + location + "/" + tool.name + "'"
		wantDir := tool.pin + `_dir := tools / "` + tool.name + `-" + ` + tool.pin + "_version"
		if !strings.Contains(pins, wantDir) || !strings.Contains(install, "test -x "+bin) {
			t.Errorf("%s: expected a cache directory keyed by its pin", tool.name)
		}
		if !strings.Contains(install, "GOBIN='"+location+"' go install "+tool.pkg+"@{{ "+tool.pin+"_version }}") {
			t.Errorf("%s: expected a pinned Go module installation", tool.name)
		}
		for _, reader := range tool.readers {
			if !strings.Contains(pins, bin+" "+reader) {
				t.Errorf("%s %s: expected the pinned binary", tool.name, reader)
			}
		}
	}
}
