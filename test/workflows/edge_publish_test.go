package workflows

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type workflow struct {
	On struct {
		Run struct {
			Workflows []string
			Types     []string
			Branches  []string
		} `yaml:"workflow_run"`
		Call struct {
			Inputs map[string]struct {
				Type string
			} `yaml:"inputs"`
		} `yaml:"workflow_call"`
	}
	Jobs map[string]struct {
		If   string
		Uses string
		With map[string]string
	}
}

func TestEdgePublish(t *testing.T) {
	const publisher = "./.github/workflows/publish.yml"
	for name, job := range readWorkflow(t, "release-please.yml").Jobs {
		if job.Uses == publisher && job.With["release_tag"] == "" {
			t.Errorf("Release job %q can publish :main without successful CI", name)
		}
	}

	for name, job := range readWorkflow(t, "auto-rc.yml").Jobs {
		if job.Uses == publisher && job.With["release_tag"] == "" {
			t.Fatalf("auto-rc job %q can share digest artefacts with the RC publisher", name)
		}
	}

	ci := readWorkflow(t, "edge-publish.yml")
	run := ci.On.Run
	if !slices.Equal(run.Workflows, []string{"CI"}) || !slices.Equal(run.Types, []string{"completed"}) || !slices.Equal(run.Branches, []string{"main"}) {
		t.Errorf("edge publishing must follow completed CI runs on main; trigger = %+v", run)
	}
	for _, job := range ci.Jobs {
		if job.Uses != publisher || job.With["release_tag"] != "" {
			continue
		}
		predicate := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(job.If, "${{"), "}}"))
		terms := strings.Split(predicate, "&&")
		for i := range terms {
			terms[i] = strings.TrimSpace(terms[i])
		}
		slices.Sort(terms)
		want := []string{
			"github.event.repository.private == false",
			"github.event.workflow_run.conclusion == 'success'",
			"github.event.workflow_run.event == 'push'",
			"github.event.workflow_run.head_repository.full_name == github.repository",
			"github.event.workflow_run.head_sha == github.sha",
		}
		if !slices.Equal(terms, want) {
			t.Errorf("edge publication must require successful CI for a public same-repository push at the workflow SHA; gate = %q", job.If)
		}
		if got := job.With["checkout_ref"]; got != "${{ github.event.workflow_run.head_sha }}" {
			t.Errorf("edge checkout must use the tested head SHA; checkout_ref = %q", got)
		}
		publish := readWorkflow(t, "publish.yml")
		if publish.On.Call.Inputs["checkout_ref"].Type != "string" || publish.Jobs["image"].With["checkout-ref"] != "${{ inputs.checkout_ref }}" {
			t.Error("publish workflow must forward the tested checkout ref to the container publisher")
		}
		return
	}
	t.Error("completed CI has no edge publisher")
}

func readWorkflow(t *testing.T, name string) workflow {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", name))
	if err != nil {
		t.Fatal(err)
	}
	var cfg workflow
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}
