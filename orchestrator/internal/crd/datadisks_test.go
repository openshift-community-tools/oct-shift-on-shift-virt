package crd

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func compactSpec() NestedClusterSpec {
	return NestedClusterSpec{StorageClassName: "rbd", Masters: NodeSizing{Count: 3}}
}

func TestDataDisksForDefaultsAndNumbering(t *testing.T) {
	s := compactSpec()
	s.DataDisks = []DataDiskSet{{Count: 2, SizeGi: 100}}
	got := s.DataDisksFor("master")
	if len(got) != 2 || got[0].Name() != "data-1" || got[1].Serial() != "sos-data-2" ||
		got[0].DVName("c1-master-0") != "c1-master-0-data-1" || got[0].StorageClassName != "rbd" {
		t.Fatalf("compact cluster: %+v", got)
	}
	if len(s.DataDisksFor("worker")) != 0 {
		t.Fatal("compact cluster: workers get nothing")
	}
	// With workers, the default moves to them; an explicit role still wins.
	s.Workers.Count = 3
	if got := s.DataDisksFor("worker"); len(got) != 2 || len(s.DataDisksFor("master")) != 0 {
		t.Fatalf("default with workers: workers %d, masters %d", len(got), len(s.DataDisksFor("master")))
	}
	// An appended entry never renames existing disks.
	before := s.DataDisksFor("worker")
	s.DataDisks = append(s.DataDisks, DataDiskSet{Count: 1, SizeGi: 500, Roles: []string{"worker", "master"}, StorageClassName: "fast"})
	after := s.DataDisksFor("worker")
	if !reflect.DeepEqual(after[:2], before) || after[2].Name() != "data-3" || after[2].StorageClassName != "fast" {
		t.Fatalf("append: before %+v, after %+v", before, after)
	}
	if m := s.DataDisksFor("master"); len(m) != 1 || m[0].Name() != "data-1" || m[0].SizeGi != 500 {
		t.Fatalf("masters after append: %+v", m)
	}
	if got, want := s.DataDiskGi(), 3*(100+100+500)+3*500; got != want {
		t.Fatalf("DataDiskGi = %d, want %d", got, want)
	}
}

func TestDataDisksWithRolesWritesTheDefault(t *testing.T) {
	s := compactSpec()
	s.DataDisks = []DataDiskSet{{Count: 1, SizeGi: 100}}
	got := s.DataDisksWithRoles()
	if !reflect.DeepEqual(got[0].Roles, []string{"master"}) || s.DataDisks[0].Roles != nil {
		t.Fatalf("got %+v (spec %+v must be unchanged)", got, s.DataDisks)
	}
	if (NestedClusterSpec{}).DataDisksWithRoles() != nil {
		t.Fatal("no disks: nil")
	}
}

func TestValidateDataDisks(t *testing.T) {
	cases := []struct {
		name  string
		sets  []DataDiskSet
		error string
	}{
		{"none", nil, ""},
		{"ok", []DataDiskSet{{Count: 1, SizeGi: 100}}, ""},
		{"count", []DataDiskSet{{Count: 0, SizeGi: 100}}, "count must be"},
		{"size", []DataDiskSet{{Count: 1, SizeGi: 5}}, "size must be"},
		{"role", []DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"storage"}}}, "unknown role"},
		{"twice", []DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"master", "master"}}}, "listed twice"},
		{"no workers", []DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"worker"}}}, "no worker nodes"},
		{"per node", []DataDiskSet{{Count: 4, SizeGi: 10}, {Count: 4, SizeGi: 10}, {Count: 1, SizeGi: 10}}, "at most 8 per node"},
		{"entries", []DataDiskSet{{Count: 1, SizeGi: 10}, {Count: 1, SizeGi: 10}, {Count: 1, SizeGi: 10}, {Count: 1, SizeGi: 10}, {Count: 1, SizeGi: 10}}, "at most 4"},
	}
	for _, c := range cases {
		s := compactSpec()
		s.DataDisks = c.sets
		err := s.ValidateDataDisks()
		if (c.error == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.error)) {
			t.Errorf("%s: got %v, want %q", c.name, err, c.error)
		}
	}
	s := compactSpec()
	s.StorageClassName = ""
	s.DataDisks = []DataDiskSet{{Count: 1, SizeGi: 100}}
	if err := s.ValidateDataDisks(); err == nil || !strings.Contains(err.Error(), "no storage class") {
		t.Errorf("no class: %v", err)
	}
}

func TestMasterRefusalWithDataDisks(t *testing.T) {
	nc := &NestedCluster{Spec: compactSpec()}
	nc.Status.LoadBalancer = LoadBalancerBastion
	if nc.MasterRefusal() != "" {
		t.Fatal("without data disks: allowed")
	}
	nc.Spec.DataDisks = []DataDiskSet{{Count: 1, SizeGi: 100}}
	if r := nc.MasterRefusal(); !strings.Contains(r, "data disks") {
		t.Fatalf("with data disks: %q", r)
	}
}

// The CRD schema's limits are the Go constants.
func TestCRDDataDisksSchemaMatchesLimits(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd struct {
		Spec struct {
			Versions []struct {
				Schema struct {
					OpenAPIV3Schema struct {
						Properties map[string]struct {
							Validations []struct {
								Rule string `json:"rule"`
							} `json:"x-kubernetes-validations"`
							Properties map[string]struct {
								MaxItems int `json:"maxItems"`
								Items    struct {
									Properties map[string]struct {
										Minimum int `json:"minimum"`
										Maximum int `json:"maximum"`
									} `json:"properties"`
								} `json:"items"`
							} `json:"properties"`
						} `json:"properties"`
					} `json:"openAPIV3Schema"`
				} `json:"schema"`
			} `json:"versions"`
		} `json:"spec"`
	}
	doc := strings.SplitN(string(raw), "\n---", 2)[0]
	if err := yaml.Unmarshal([]byte(doc), &crd); err != nil {
		t.Fatal(err)
	}
	spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	dd := spec.Properties["dataDisks"]
	count, size := dd.Items.Properties["count"], dd.Items.Properties["sizeGi"]
	if dd.MaxItems != MaxDataDiskSets || count.Minimum != 1 || count.Maximum != MaxDataDisksPerSet ||
		size.Minimum != MinDataDiskGi || size.Maximum != MaxDataDiskGi {
		t.Fatalf("CRD dataDisks limits differ from the Go constants: %+v", dd)
	}
	ruled := false
	for _, v := range spec.Validations {
		if strings.Contains(v.Rule, "oldSelf.dataDisks") {
			ruled = true
			for i := 0; i < MaxDataDiskSets; i++ {
				if !strings.Contains(v.Rule, "self.dataDisks["+string(rune('0'+i))+"] == oldSelf.dataDisks[") {
					t.Errorf("append-only rule does not check entry %d", i)
				}
			}
		}
	}
	if !ruled {
		t.Fatal("no append-only rule for spec.dataDisks")
	}
}

func TestBuildQuickSpecDataDisks(t *testing.T) {
	s := LabSettings{BaseDomain: "lab.example", OCPVersion: "4.22", StorageClassName: "rbd", DataDiskCount: 1}
	spec, problems := BuildQuickSpec("q1", s, true, nil, nil, nil)
	if len(spec.DataDisks) != 1 || spec.DataDisks[0].SizeGi != 100 || spec.DataDisks[0].Count != 1 {
		t.Fatalf("data disks %+v", spec.DataDisks)
	}
	for _, p := range problems {
		if strings.Contains(p, "data disks") {
			t.Fatalf("unexpected problem %q", p)
		}
	}
	s.DataDiskCount = 9
	if _, problems := BuildQuickSpec("q1", s, true, nil, nil, nil); !strings.Contains(strings.Join(problems, ";"), "data disks") {
		t.Fatalf("9 disks: problems %v", problems)
	}
}

// The node list the wizard sends decides which roles exist: a stale worker
// count on a compact cluster must not move the default to workers.
func TestDataDiskRolesFollowNodeNames(t *testing.T) {
	s := compactSpec()
	s.Workers.Count = 2 // stale: the wizard's compact topology sends no workers
	s.NodeNames = []NodeNameEntry{{Name: "m0", Role: "master"}, {Name: "m1", Role: "master"}, {Name: "m2", Role: "master"}}
	if r := s.DefaultDataDiskRoles(); len(r) != 1 || r[0] != "master" {
		t.Fatalf("default roles %v", r)
	}
	s.DataDisks = []DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"worker"}}}
	if err := s.ValidateDataDisks(); err == nil || !strings.Contains(err.Error(), "no worker nodes") {
		t.Fatalf("workers from a stale count: %v", err)
	}
}
