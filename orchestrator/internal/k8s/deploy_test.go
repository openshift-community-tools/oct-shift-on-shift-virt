package k8s

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

// Storefront updates replace the orchestrator Deployment's spec but keep the
// values of the env vars listed in communitytools.io/preserve-env: the
// settings an admin tunes per cluster. The list must keep AUTH_MODE and name
// only variables the orchestrator reads (a typo would silently stop
// preserving a setting).
func TestOrchestratorPreservesAdminEnv(t *testing.T) {
	dep := orchestratorDeployment(t)
	list := dep.Annotations["communitytools.io/preserve-env"]
	if list == "" {
		t.Fatal("deploy/install.yaml: sos-orchestrator has no communitytools.io/preserve-env annotation")
	}

	read := map[string]bool{"AUTH_MODE": true} // read by backend-security-kit
	getenv := regexp.MustCompile(`Getenv\("([A-Z0-9_]+)"\)`)
	err := filepath.WalkDir("../..", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		src, err := os.ReadFile(path)
		for _, m := range getenv.FindAllStringSubmatch(string(src), -1) {
			read[m[1]] = true
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Split(list, ",")
	if names[0] != "AUTH_MODE" {
		t.Errorf("AUTH_MODE must be preserved first, got %q", list)
	}
	for _, n := range names {
		if !read[strings.TrimSpace(n)] {
			t.Errorf("preserve-env lists %q, which the orchestrator does not read", n)
		}
	}
}

// Two orchestrators must never run at once: during a rolling update both
// drove the same clusters (MountISO, teardown sweeps).
func TestOrchestratorRecreatesOnUpdate(t *testing.T) {
	dep := orchestratorDeployment(t)
	if dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || dep.Spec.Strategy.RollingUpdate != nil {
		t.Errorf("sos-orchestrator strategy %+v, want Recreate", dep.Spec.Strategy)
	}
}

func orchestratorDeployment(t *testing.T) appsv1.Deployment {
	t.Helper()
	b, err := os.ReadFile("../../../deploy/install.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range strings.Split(string(b), "\n---\n") {
		var d appsv1.Deployment
		if err := yaml.Unmarshal([]byte(doc), &d); err != nil {
			t.Fatal(err)
		}
		if d.Kind == "Deployment" && d.Name == "sos-orchestrator" {
			return d
		}
	}
	t.Fatal("deploy/install.yaml has no sos-orchestrator Deployment")
	return appsv1.Deployment{}
}
