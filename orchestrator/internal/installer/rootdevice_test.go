package installer

import (
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
)

// Every host's install disk is pinned to the root disk: with data disks the
// agent installer would otherwise choose among all eligible disks.
func TestAgentConfigPinsTheRootDisk(t *testing.T) {
	out := GenerateAgentConfig(crd.NestedClusterSpec{ClusterName: "c1"}, []HostConfig{
		{Name: "m0", Role: "master", MAC: "52:54:00:00:00:01", IP: "10.0.0.100"},
		{Name: "m1", Role: "master", MAC: "52:54:00:00:00:02", IP: "10.0.0.101"},
	})
	var cfg struct {
		Hosts []struct {
			Hostname        string `json:"hostname"`
			RootDeviceHints struct {
				DeviceName string `json:"deviceName"`
			} `json:"rootDeviceHints"`
			Interfaces []struct {
				MacAddress string `json:"macAddress"`
			} `json:"interfaces"`
		} `json:"hosts"`
	}
	if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
		t.Fatalf("agent-config is not YAML: %v\n%s", err, out)
	}
	if len(cfg.Hosts) != 2 {
		t.Fatalf("hosts: %+v", cfg.Hosts)
	}
	for _, h := range cfg.Hosts {
		if h.RootDeviceHints.DeviceName != "/dev/vda" || len(h.Interfaces) != 1 {
			t.Errorf("host %s: %+v\n%s", h.Hostname, h, out)
		}
	}
}
