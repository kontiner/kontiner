package manifest

import (
	"strings"
	"testing"
)

func autoscaled(workloadDoc, spec string) string {
	return box("    - {kind: Workload, name: web}\n    - {kind: Autoscaler, name: cpu}\n") + workloadDoc +
		"---\n" + head + "kind: Autoscaler\nmetadata: {name: cpu}\nspec: " + spec + "\n"
}

func TestAutoscaler(t *testing.T) {
	b := parse(t, autoscaled(workload("web", ""), "{workload: web, minReplicas: 2, maxReplicas: 10}"))
	sc, ok := b.Autoscale(b.Workloads[0])
	if !ok || sc != (Scaling{"horizontal", 2, 10, 0.7}) {
		t.Errorf("%+v %v", sc, ok)
	}
	if w := Warnings(b); len(w) != 0 {
		t.Errorf("warnings: %q", w)
	}
	if got := b.WithoutDefaultScaling().Workloads[0].Spec.Scaling; got != (Scaling{}) {
		t.Errorf("scaling key beside an Autoscaler: %+v", got)
	}
	b.Workloads[0].Spec.Replicas = 0
	if _, ok := b.Autoscale(b.Workloads[0]); ok {
		t.Error("scales a stopped workload")
	}
	if w := Warnings(b); len(w) != 1 || !strings.Contains(w[0], "stopped") {
		t.Errorf("warnings of a stopped workload: %q", w)
	}
}

func TestAutoscalerRejections(t *testing.T) {
	const ok = "{workload: web, minReplicas: 2, maxReplicas: 10}"
	web := workload("web", "")
	for _, c := range []struct{ name, doc, want string }{
		{"no bounds", autoscaled(web, "{workload: web}"), "minReplicas and maxReplicas are required"},
		{"no maximum", autoscaled(web, "{workload: web, minReplicas: 2}"), "minReplicas and maxReplicas are required"},
		{"negative", autoscaled(web, "{workload: web, minReplicas: -1, maxReplicas: 3}"), "minReplicas must be at least 1"},
		{"reversed", autoscaled(web, "{workload: web, minReplicas: 5, maxReplicas: 3}"), "maxReplicas 3 below minReplicas 5"},
		{"target", autoscaled(web, "{workload: web, minReplicas: 2, maxReplicas: 3, targetCPUUtilization: 70}"), "targetCPUUtilization must be above 0"},
		{"typo", autoscaled(web, "{workload: web, minReplicas: 2, maxReplicas: 3, target: 0.7}"), "field target not found"},
		{"workload", autoscaled(web, "{workload: api, minReplicas: 2, maxReplicas: 3}"), `workload "api" is not in this Box`},
		{"no CPU request", autoscaled(strings.Replace(web, "cpu: 100m, ", "", 1), ok), "needs resources.requests.cpu"},
		{"global", autoscaled(strings.Replace(web, "replicas: 2", "mode: global", 1), ok), "mode global"},
		{"scaling key", autoscaled(workload("web", "  scaling: {mode: manual}\n"), ok), "also has a scaling key"},
		{"unavailable", autoscaled(strings.Replace(workload("web", "  rollout: {maxUnavailable: 3}\n"), "replicas: 2", "replicas: 4", 1), ok), "must not exceed minReplicas"},
		{"volumes", strings.Replace(autoscaled(strings.Replace(workload("web", "  volumes: [{name: data, mountPath: /data}]\n"), "replicas: 2", "replicas: 1", 1), ok),
			"  members:\n", "  members:\n    - {kind: Volume, name: data}\n", 1), "has volumes"},
		{"two", strings.Replace(autoscaled(web, ok), "  members:\n", "  members:\n    - {kind: Autoscaler, name: more}\n", 1) +
			"---\n" + head + "kind: Autoscaler\nmetadata: {name: more}\nspec: " + ok + "\n", `already has Autoscaler "cpu"`},
	} {
		expectProblem(t, c.name, c.doc, c.want)
	}
}

// The warning about the scaling key shows an Autoscaler that can be pasted.
func TestScalingKeyWarnings(t *testing.T) {
	members := "    - {kind: Workload, name: web}\n"
	of := func(extra string) string {
		w := Warnings(parse(t, box(members)+workload("web", extra)))
		return strings.Join(w, "\n")
	}
	if w := of(""); w != "" {
		t.Errorf("no key: %q", w)
	}
	for mode, want := range map[string]string{"manual": "replicas is the count", "verticalRecommend": "for every workload"} {
		if w := of("  scaling: {mode: " + mode + "}\n"); !strings.Contains(w, want) {
			t.Errorf("%s: %q", mode, w)
		}
	}
	w := of("  scaling: {maxReplicas: 5, targetCPUUtilization: 0.5}\n")
	_, doc, ok := strings.Cut(w, "add:\n")
	if !ok || !strings.Contains(w, "{kind: Autoscaler, name: web}") {
		t.Fatalf("%q", w)
	}
	b := parse(t, box(members+"    - {kind: Autoscaler, name: web}\n")+workload("web", "")+doc+"\n")
	if sc, _ := b.Autoscale(b.Workloads[0]); sc != (Scaling{"horizontal", 1, 5, 0.5}) {
		t.Errorf("%+v from %s", sc, doc)
	}
}
