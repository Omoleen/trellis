package config_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// A pod's grace period must cover preStop and every shutdown budget (BASE
// §10.6): shorter, and the kubelet kills the process mid-drain.
func TestGracePeriodsCoverTheShutdownBudgets(t *testing.T) {
	var cm struct {
		Data map[string]string `yaml:"data"`
	}
	readOne(t, "../../deploy/k8s/config.yaml", &cm)
	var budget time.Duration
	for _, k := range []string{"SHUTDOWN_INTAKE", "SHUTDOWN_PROCESSING", "SHUTDOWN_CLOSE"} {
		d, err := time.ParseDuration(cm.Data[k])
		if err != nil {
			t.Fatalf("config.yaml %s: %v", k, err)
		}
		budget += d
	}
	for _, file := range []string{"../../deploy/k8s/api.yaml", "../../deploy/k8s/worker.yaml"} {
		var dep struct {
			Kind string `yaml:"kind"`
			Spec struct {
				Template struct {
					Spec struct {
						Grace      int `yaml:"terminationGracePeriodSeconds"`
						Containers []struct {
							Lifecycle struct {
								PreStop struct {
									Sleep struct {
										Seconds int `yaml:"seconds"`
									} `yaml:"sleep"`
								} `yaml:"preStop"`
							} `yaml:"lifecycle"`
						} `yaml:"containers"`
					} `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		readOne(t, file, &dep)
		pod := dep.Spec.Template.Spec
		if dep.Kind != "Deployment" || len(pod.Containers) == 0 {
			t.Fatalf("%s: the first document is not a Deployment", file)
		}
		need := budget + time.Duration(pod.Containers[0].Lifecycle.PreStop.Sleep.Seconds)*time.Second
		if got := time.Duration(pod.Grace) * time.Second; got <= need {
			t.Errorf("%s: terminationGracePeriodSeconds %s, want more than preStop + budgets = %s", file, got, need)
		}
	}
}

// readOne decodes the first YAML document of file.
func readOne(t *testing.T, file string, v any) {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.NewDecoder(bytes.NewReader(raw)).Decode(v); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("%s: %v", file, err)
	}
}
