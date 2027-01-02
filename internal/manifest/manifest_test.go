package manifest

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func parseFile(t *testing.T, path string) *Bundle {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b, err := Parse(f)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return b
}

// The manifests shipped in docs and examples must stay valid.
func TestShippedManifestsParse(t *testing.T) {
	notes := parseFile(t, "testdata/notes.yaml") // extracted from docs/deploy-box.md
	if notes.Box != "notes" || len(notes.Workloads) != 1 || len(notes.Services) != 1 || len(notes.Ingresses) != 1 ||
		len(notes.Volumes) != 1 || notes.Workloads[0].Spec.Scaling.Mode != "verticalRecommend" {
		t.Errorf("notes = %+v", notes)
	}
	obs := parseFile(t, "../../examples/observability/box.yaml")
	if obs.Box != "observability" || len(obs.Workloads) != 2 || len(obs.Volumes) != 2 {
		t.Errorf("observability = %+v", obs)
	}
}

const head = "apiVersion: kontiner.io/v1alpha1\n"

func box(members string) string {
	return head + "kind: Box\nmetadata: {name: app}\nspec:\n  members:\n" + members
}

func workload(name, extra string) string {
	return "---\n" + head + "kind: Workload\nmetadata: {name: " + name + "}\nspec:\n  image: registry.lab.example/app:1\n  replicas: 2\n" +
		"  resources: {requests: {cpu: 100m, memory: 64Mi}}\n" + extra
}

func expectProblem(t *testing.T, name, doc, want string) {
	t.Helper()
	_, err := Parse(strings.NewReader(doc))
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("%s: err = %v, want invalid", name, err)
		return
	}
	if !strings.Contains(err.Error(), want) {
		t.Errorf("%s: %q not in:\n%v", name, want, err)
	}
}

func TestRejections(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	cases := []struct{ name, doc, want string }{
		{"typo field", box(m) + workload("web", "  replica: 3\n"), "field replica not found"},
		{"bad user", box(m) + workload("web", "  user: \"redis; rm\"\n"), "user \"redis; rm\" must be"},
		{"typo in box", head + "kind: Box\nmetadata: {name: app}\nspec: {member: []}\n", "field member not found"},
		{"bad version", strings.Replace(box(m)+workload("web", ""), "v1alpha1", "v9", 1), "apiVersion must be"},
		{"bad name", box(m) + strings.Replace(workload("web", ""), "name: web", "name: Web_1", 1), "lowercase DNS label"},
		{"no box", workload("web", "")[4:], "no Box document"},
		{"two boxes", box(m) + "---\n" + strings.Replace(box(m), "name: app", "name: other", 1) + workload("web", ""), "exactly one Box"},
		{"box not first", workload("web", "")[4:] + "---\n" + box(m), "must be the first document"},
		{"member without doc", box(m+"    - {kind: Service, name: web}\n") + workload("web", ""), "Service/web has no document"},
		{"doc not member", box(m) + workload("web", "") + workload("api", ""), "Workload/api has a document but is not a member"},
		{"volume doc", box(m) + "---\n" + head + "kind: Volume\nmetadata: {name: data}\nspec: {}\n" + workload("web", ""), "apply creates it"},
		{"unknown kind", box(m) + "---\n" + head + "kind: Deployment\nmetadata: {name: x}\nspec: {}\n" + workload("web", ""), "unknown kind"},
		{"duplicate", box(m) + workload("web", "") + workload("web", ""), "duplicate document"},
		{"image", box(m) + strings.Replace(workload("web", ""), "registry.lab.example/app:1", "UPPER/app", 1), "image"},
		{"no request", box(m) + strings.Replace(workload("web", ""), "cpu: 100m, ", "", 1), "requests.cpu is required"},
		{"limit below request", box(m) + workload("web", "    limits: {}\n")[:0] + strings.Replace(workload("web", ""), "{requests: {cpu: 100m, memory: 64Mi}}", "{requests: {cpu: 100m, memory: 64Mi}, limits: {cpu: 50m}}", 1), "limits.cpu"},
		{"volume not member", box(m) + workload("web", "  volumes: [{name: data, mountPath: /data}]\n"), "not a member of this Box"},
		{"stateful replicas", box(m+"    - {kind: Volume, name: data}\n") + workload("web", "  volumes: [{name: data, mountPath: /data}]\n"), "single-writer"},
		{"relative mount", box(m+"    - {kind: Volume, name: data}\n") + strings.Replace(workload("web", "  volumes: [{name: data, mountPath: ../etc}]\n"), "replicas: 2", "replicas: 1", 1), "absolute path"},
		{"secret ref", box(m) + workload("web", "  secrets: [{ref: '../x', mountPath: /run/secrets/x}]\n"), "Box-local name"},
		{"hpa stateful", box(m+"    - {kind: Volume, name: data}\n") + strings.Replace(workload("web", "  volumes: [{name: data, mountPath: /data}]\n  scaling: {mode: horizontal, minReplicas: 1, maxReplicas: 3, targetCPUUtilization: 0.6}\n"), "replicas: 2", "replicas: 1", 1), "stateless"},
		{"hpa without cpu request", box(m) + strings.Replace(workload("web", "  scaling: {mode: horizontal, minReplicas: 1, maxReplicas: 3, targetCPUUtilization: 0.6}\n"), "cpu: 100m, ", "", 1), "needs resources.requests.cpu"},
		{"bounds without cpu request", box(m) + strings.Replace(workload("web", "  scaling: {maxReplicas: 3}\n"), "cpu: 100m, ", "", 1), "needs resources.requests.cpu"},
		{"hpa fields in manual", box(m) + workload("web", "  scaling: {mode: manual, maxReplicas: 3}\n"), "apply only to scaling mode horizontal"},
		{"bad mode", box(m) + workload("web", "  scaling: {mode: auto}\n"), "scaling.mode"},
		{"service ref", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: other, protocol: http, port: 80, targetPort: 8080}\n", `workload "other" is not in this Box`},
		{"nodePort range", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, type: NodePort, nodePort: 8080}\n", "nodePort 8080 must be 30000-32767"},
		{"nodePort without type", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, nodePort: 30001}\n", "nodePort needs type: NodePort"},
		{"service type", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, type: LoadBalancer}\n", "type must be NodePort"},
		{"nodePort twice", box(m+"    - {kind: Service, name: web}\n    - {kind: Service, name: web2}\n") + workload("web", "") +
			"---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, type: NodePort, nodePort: 30001}\n" +
			"---\n" + head + "kind: Service\nmetadata: {name: web2}\nspec: {workload: web, protocol: tcp, port: 81, targetPort: 8081, type: NodePort, nodePort: 30001}\n", "nodePort 30001 is also used by Service"},
		{"shareWith name", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, shareWith: [Shop_1]}\n", `shareWith: "Shop_1" is not a Box name`},
		{"shareWith star and names", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 80, targetPort: 8080, shareWith: ['*', shop]}\n", `"*" alone`},
		{"privileged port", box(m+"    - {kind: Service, name: web}\n") + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: http, port: 80, targetPort: 80}\n", "privileged"},
		{"ingress host", box(m+"    - {kind: Service, name: web}\n    - {kind: Ingress, name: web}\n") + workload("web", "") +
			"---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: http, port: 80, targetPort: 8080}\n" +
			"---\n" + head + "kind: Ingress\nmetadata: {name: web}\nspec: {host: 'bad host', path: /, service: web, tlsRef: kv/ingress/web}\n", "Ingress"},
		{"env name", box(m) + workload("web", "  env: [{name: 1BAD, value: x}]\n"), "env name \"1BAD\""},
		{"env twice", box(m) + workload("web", "  env: [{name: A, value: x}, {name: A, value: y}]\n"), "env A is set twice"},
		{"relative file", box(m) + workload("web", "  files: [{path: etc/app.conf, content: x}]\n"), "unique, clean absolute path"},
		{"dotdot file", box(m) + workload("web", "  files: [{path: /etc/../x, content: x}]\n"), "unique, clean absolute path"},
		{"duplicate file", box(m) + workload("web", "  files: [{path: /etc/a, content: x}, {path: /etc/a, content: y}]\n"), "unique, clean absolute path"},
		{"file in volume", box(m+"    - {kind: Volume, name: data}\n") + strings.Replace(workload("web", "  volumes: [{name: data, mountPath: /data}]\n  files: [{path: /data/x.conf, content: x}]\n"), "replicas: 2", "replicas: 1", 1), "inside the mount at /data"},
		{"files too big", box(m) + workload("web", "  files: [{path: /etc/a, content: '"+strings.Repeat("x", MaxFileBytes+1)+"'}]\n"), "files total"},
		{"config ref", box(m) + workload("web", "  configs: [{ref: '../x', mountPath: /etc/app}]\n"), "config ref \"../x\" must be a Box-local name"},
		{"config mount", box(m) + workload("web", "  configs: [{ref: app, mountPath: etc}]\n"), "mountPath must be a unique absolute path"},
		{"file in config", box(m) + workload("web", "  configs: [{ref: app, mountPath: /etc/app}]\n  files: [{path: /etc/app/x, content: x}]\n"), "inside the mount at /etc/app"},
		{"config env twice", box(m) + workload("web", "  configEnvFrom: [{ref: app}, {ref: app}]\n"), "must name a Config once"},
		{"resolved not in yaml", box(m) + workload("web", "  configFiles: [{path: /x, content: y}]\n"), "field configFiles not found"},
		{"external config path", box(m+"    - {kind: ExternalConfig, name: app}\n") + workload("web", "") + "---\n" + head + "kind: ExternalConfig\nmetadata: {name: app}\nspec: {vaultPath: ../x}\n", "ExternalConfig \"app\": invalid relative vaultPath"},
		{"pull secret ref", box(m) + workload("web", "  imagePullSecrets: [{ref: '../x'}]\n"), "imagePullSecrets ref \"../x\" must be a unique Box-local Secret name"},
		{"pull secret twice", box(m) + workload("web", "  imagePullSecrets: [{ref: ghcr}, {ref: ghcr}]\n"), "imagePullSecrets ref \"ghcr\""},
		{"pull secrets cap", box(m) + workload("web", "  imagePullSecrets: [{ref: a}, {ref: b}, {ref: c}, {ref: d}, {ref: e}, {ref: f}, {ref: g}, {ref: h}, {ref: i}]\n"), "at most 8 imagePullSecrets"},
		{"secret env ref", box(m) + workload("web", "  secretEnvFrom: [{ref: '../x'}]\n"), "secretEnvFrom \"../x\" must name a Box Secret once"},
		{"secret env twice", box(m) + workload("web", "  secretEnvFrom: [{ref: app}, {ref: app}]\n"), "secretEnvFrom \"app\" must name a Box Secret once"},
		{"not yaml", "{{{", "document 1"},
	}
	for _, c := range cases {
		expectProblem(t, c.name, c.doc, c.want)
	}
}

func TestServiceShareWith(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n    - {kind: Service, name: web}\n"
	for _, share := range []string{"['*']", "[shop, blog]"} {
		b, err := Parse(strings.NewReader(box(m) + workload("web", "") + "---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: tcp, port: 8080, targetPort: 8080, shareWith: " + share + "}\n"))
		if err != nil {
			t.Fatalf("%s: %v", share, err)
		}
		if len(b.Services[0].Spec.ShareWith) == 0 {
			t.Errorf("%s: shareWith lost", share)
		}
	}
}

// secretEnvFrom takes a plain Box Secret (kt secret set) as well as one an
// ExternalSecret member syncs from Vault.
func TestSecretEnvFromBoxSecret(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	b, err := Parse(strings.NewReader(box(m) + workload("web", "  secretEnvFrom: [{ref: app-secret}]\n")))
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Workloads[0].Spec.SecretEnvFrom; len(got) != 1 || got[0].Ref != "app-secret" {
		t.Errorf("secretEnvFrom = %v", got)
	}
	vault := box(m+"    - {kind: ExternalSecret, name: db}\n") + workload("web", "  secretEnvFrom: [{ref: db}, {ref: app-secret}]\n") +
		"---\n" + head + "kind: ExternalSecret\nmetadata: {name: db}\nspec: {vaultPath: database/primary}\n"
	if _, err := Parse(strings.NewReader(vault)); err != nil {
		t.Errorf("ExternalSecret and Box Secret together: %v", err)
	}
}

func TestImagePullSecrets(t *testing.T) {
	b, err := Parse(strings.NewReader(box("    - {kind: Workload, name: web}\n") + workload("web", "  imagePullSecrets: [{ref: ghcr}, {ref: hub}]\n")))
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Workloads[0].Spec.ImagePullSecrets; len(got) != 2 || got[0].Ref != "ghcr" || got[1].Ref != "hub" {
		t.Errorf("imagePullSecrets = %v", got)
	}
}

func TestAllProblemsReported(t *testing.T) {
	doc := box("    - {kind: Workload, name: web}\n") + strings.Replace(workload("web", "  scaling: {mode: auto}\n"), "cpu: 100m, ", "", 1)
	_, err := Parse(strings.NewReader(doc))
	var e *Error
	if !errors.As(err, &e) || len(e.Problems) < 2 {
		t.Errorf("want several problems at once, got %v", err)
	}
}

func TestSizeLimit(t *testing.T) {
	big := box("    - {kind: Workload, name: web}\n") + "# " + strings.Repeat("x", MaxBytes)
	expectProblem(t, "too big", big, "larger than")
}

func TestRolloutPolicy(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	b, err := Parse(strings.NewReader(box(m) + workload("web", "")))
	if err != nil {
		t.Fatal(err)
	}
	w := b.Workloads[0].Spec
	if w.Rollout.Surge() != 1 || w.Rollout.Unavailable() != 0 || w.Deadline() != DefaultProgressDeadline {
		t.Errorf("defaults: %d %d %s", w.Rollout.Surge(), w.Rollout.Unavailable(), w.Deadline())
	}
	b, _ = Parse(strings.NewReader(box(m) + workload("web", "  rollout: {maxSurge: 0, maxUnavailable: 1}\n  progressDeadline: 3m\n")))
	if w := b.Workloads[0].Spec; w.Rollout.Surge() != 0 || w.Rollout.Unavailable() != 1 || w.Deadline() != 3*time.Minute {
		t.Errorf("explicit: %+v", w.Rollout)
	}
	expectProblem(t, "both zero", box(m)+workload("web", "  rollout: {maxSurge: 0, maxUnavailable: 0}\n"), "cannot both be 0")
	expectProblem(t, "too unavailable", box(m)+workload("web", "  rollout: {maxUnavailable: 3}\n"), "must not exceed replicas")
	expectProblem(t, "deadline", box(m)+workload("web", "  progressDeadline: 5s\n"), "progressDeadline")
	expectProblem(t, "stateful rollout", box(m+"    - {kind: Volume, name: data}\n")+strings.Replace(workload("web", "  volumes: [{name: data, mountPath: /d}]\n  rollout: {maxSurge: 1}\n"), "replicas: 2", "replicas: 1", 1), "do not apply")
}

func TestStopTimeout(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	for extra, want := range map[string]time.Duration{
		"":                       DefaultStopTimeout,
		"  stopTimeout: 1s\n":    time.Second,
		"  stopTimeout: 1m30s\n": 90 * time.Second,
		"  stopTimeout: 10m\n  progressDeadline: 11m\n": MaxStopTimeout,
	} {
		b, err := Parse(strings.NewReader(box(m) + workload("web", extra)))
		if err != nil {
			t.Errorf("%q: %v", extra, err)
		} else if got := b.Workloads[0].Spec.StopTime(); got != want {
			t.Errorf("%q: %s, want %s", extra, got, want)
		}
	}
	for _, d := range []string{"0s", "500ms", "-5s", "11m", "30", "soon"} {
		expectProblem(t, d, box(m)+workload("web", "  stopTimeout: "+d+"\n  progressDeadline: 1h\n"), "stopTimeout must be a duration between 1s and 10m")
	}
	expectProblem(t, "default deadline", box(m)+workload("web", "  stopTimeout: 10m\n"), "stopTimeout must be shorter than progressDeadline (10m0s)")
	expectProblem(t, "own deadline", box(m)+workload("web", "  stopTimeout: 1m\n  progressDeadline: 1m\n"), "stopTimeout must be shorter than progressDeadline (1m0s)")
}

func TestWarnings(t *testing.T) {
	const ready = "  readiness: {path: /ready, port: 8080}\n"
	doc := func(kind, name, spec string) string {
		return "---\n" + head + "kind: " + kind + "\nmetadata: {name: " + name + "}\nspec: " + spec + "\n"
	}
	service := doc("Service", "front", "{workload: web, protocol: http, port: 80, targetPort: 8080}")
	ingress := func(name string) string {
		return doc("Ingress", name, "{host: "+name+".lab.example, path: /, service: front, tlsRef: tls}")
	}
	base := "    - {kind: Workload, name: web}\n    - {kind: Service, name: front}\n"
	one := base + "    - {kind: Ingress, name: a}\n"
	for name, c := range map[string]struct {
		doc  string
		want int
	}{
		"no readiness check": {box(one) + workload("web", "") + service + ingress("a"), 1},
		"readiness check":    {box(one) + workload("web", ready) + service + ingress("a"), 0},
		"no Ingress":         {box(base) + workload("web", "") + service, 0},
		"two Ingresses":      {box(one+"    - {kind: Ingress, name: b}\n") + workload("web", "") + service + ingress("a") + ingress("b"), 1},
		"another workload":   {box(one+"    - {kind: Workload, name: job}\n") + workload("web", ready) + workload("job", "") + service + ingress("a"), 0},
	} {
		b, err := Parse(strings.NewReader(c.doc))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		got := Warnings(b)
		if len(got) != c.want || c.want > 0 && !strings.Contains(got[0], `Workload "web" is behind Ingress "a"`) {
			t.Errorf("%s: %q, want %d", name, got, c.want)
		}
	}
}

func cronJob(name, extra string) string {
	return "---\n" + head + "kind: CronJob\nmetadata: {name: " + name + "}\nspec:\n  schedule: \"0 2 * * *\"\n" + extra +
		"  job:\n    image: registry.lab.example/backup:1\n    command: [/bin/sh, -c, \"echo backup\"]\n" +
		"    resources: {requests: {cpu: 100m, memory: 64Mi}}\n"
}

func TestCronJob(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n    - {kind: CronJob, name: backup}\n"
	b, err := Parse(strings.NewReader(box(m) + workload("web", "") + cronJob("backup", "  timeZone: Asia/Jakarta\n  concurrencyPolicy: Replace\n  history: 5\n")))
	if err != nil {
		t.Fatal(err)
	}
	c := b.CronJobs[0]
	if c.Name != "backup" || c.Spec.Policy() != ConcurrencyReplace || c.Spec.Keep() != 5 || c.Spec.Location().String() != "Asia/Jakarta" ||
		c.Spec.RunFor() != DefaultActiveDeadline || c.Spec.StartWithin() != DefaultStartingDeadline || len(c.Spec.Job.Command) != 3 {
		t.Fatalf("cronjob = %+v", c)
	}
	m2 := "    - {kind: CronJob, name: backup}\n"
	vol := "    - {kind: Volume, name: data}\n    - {kind: CronJob, name: backup}\n"
	for _, c := range []struct{ name, doc, want string }{
		{"bad schedule", box(m2) + strings.Replace(cronJob("backup", ""), "0 2 * * *", "0 25 * * *", 1), "schedule: cron"},
		{"bad zone", box(m2) + cronJob("backup", "  timeZone: Mars/Base\n"), "not an IANA time zone"},
		{"bad policy", box(m2) + cronJob("backup", "  concurrencyPolicy: Sometimes\n"), "concurrencyPolicy must be"},
		{"short deadline", box(m2) + cronJob("backup", "  activeDeadline: 10s\n"), "activeDeadline must be"},
		{"history", box(m2) + cronJob("backup", "  history: 99\n"), "history must be between"},
		{"replicas", box(m2) + strings.Replace(cronJob("backup", ""), "    command:", "    replicas: 2\n    command:", 1), "job.replicas is not allowed"},
		{"volumes", box(vol) + strings.Replace(cronJob("backup", ""), "    command:", "    volumes: [{name: data, mountPath: /data}]\n    command:", 1), "job.volumes are not supported"},
		{"no image", box(m2) + strings.Replace(cronJob("backup", ""), "registry.lab.example/backup:1", "\"\"", 1), "CronJob \"backup\" job: image"},
		{"name clash", box("    - {kind: Workload, name: backup}\n    - {kind: CronJob, name: backup}\n") + workload("backup", "") + cronJob("backup", ""), "share a name"},
		{"not member", box("    - {kind: Workload, name: web}\n") + workload("web", "") + cronJob("backup", ""), "CronJob/backup has a document but is not a member"},
	} {
		expectProblem(t, c.name, c.doc, c.want)
	}
}

func TestAutoscaleDefaults(t *testing.T) {
	cpu := Resources{Requests: ResourceList{CPU: "100m"}}
	for _, c := range []struct {
		name string
		spec WorkloadSpec
		ok   bool
		want Scaling
	}{
		{"default", WorkloadSpec{Replicas: 1, Resources: cpu}, true, Scaling{"horizontal", 1, 2, 0.7}},
		{"replicas above default max", WorkloadSpec{Replicas: 3, Resources: cpu}, true, Scaling{"horizontal", 1, 3, 0.7}},
		{"bounds only", WorkloadSpec{Replicas: 1, Resources: cpu, Scaling: Scaling{MaxReplicas: 5}}, true, Scaling{"horizontal", 1, 5, 0.7}},
		{"min above default max", WorkloadSpec{Replicas: 1, Resources: cpu, Scaling: Scaling{Mode: "horizontal", MinReplicas: 4}}, true, Scaling{"horizontal", 4, 4, 0.7}},
		{"manual", WorkloadSpec{Replicas: 1, Resources: cpu, Scaling: Scaling{Mode: "manual"}}, false, Scaling{Mode: "manual"}},
		{"volumes", WorkloadSpec{Replicas: 1, Resources: cpu, Volumes: []VolumeMount{{Name: "d", MountPath: "/d"}}}, false, Scaling{}},
		{"no cpu request", WorkloadSpec{Replicas: 1}, false, Scaling{}},
		{"stopped", WorkloadSpec{Replicas: 0, Resources: cpu}, false, Scaling{}},
	} {
		got, ok := c.spec.Autoscale()
		if ok != c.ok || got != c.want {
			t.Errorf("%s: %+v %v, want %+v %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

func TestWhenNodeLost(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	for extra, want := range map[string]bool{"": true, "  whenNodeLost: replace\n": true, "  whenNodeLost: wait\n": false} {
		b, err := Parse(strings.NewReader(box(m) + workload("web", extra)))
		if err != nil {
			t.Errorf("%q: %v", extra, err)
		} else if got := b.Workloads[0].Spec.ReplaceLost(); got != want {
			t.Errorf("%q: %v, want %v", extra, got, want)
		}
	}
	job := box("    - {kind: CronJob, name: backup}\n") + strings.Replace(cronJob("backup", ""), "    image:", "    whenNodeLost: wait\n    image:", 1)
	expectProblem(t, "in a CronJob", job, "job takes no")
	expectProblem(t, "unknown value", box(m)+workload("web", "  whenNodeLost: never\n"), "whenNodeLost must be replace or wait")
	expectProblem(t, "with volumes", box(m+"    - {kind: Volume, name: data}\n")+strings.Replace(workload("web", "  volumes: [{name: data, mountPath: /d}]\n  whenNodeLost: replace\n"), "replicas: 2", "replicas: 1", 1), "does not apply to a workload with volumes")
}

func TestLiveness(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	b, err := Parse(strings.NewReader(box(m) + workload("web", "  liveness: {path: /live, port: 8080}\n")))
	if err != nil {
		t.Fatal(err)
	}
	if l := b.Workloads[0].Spec.Liveness; l == nil || *l != (Probe{Path: "/live", Port: 8080}) {
		t.Errorf("%+v", l)
	}
	expectProblem(t, "path", box(m)+workload("web", "  liveness: {path: live, port: 8080}\n"), "liveness needs an absolute path")
	expectProblem(t, "port", box(m)+workload("web", "  liveness: {path: /live}\n"), "liveness needs an absolute path")
	job := box("    - {kind: CronJob, name: backup}\n") + strings.Replace(cronJob("backup", ""), "    image:", "    liveness: {path: /live, port: 80}\n    image:", 1)
	expectProblem(t, "in a CronJob", job, "job takes no")
}

func TestNodeLabels(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	b, err := Parse(strings.NewReader(box(m) + workload("web", "  nodeSelector: {disk: ssd, gpu: true, zone: 1}\n  nodePreference: {rack: \"\"}\n")))
	if err != nil {
		t.Fatal(err)
	}
	s := b.Workloads[0].Spec
	if s.NodeSelector["gpu"] != "true" || s.NodeSelector["zone"] != "1" || len(s.NodeSelector) != 3 || len(s.NodePreference) != 1 {
		t.Errorf("%v %v", s.NodeSelector, s.NodePreference)
	}
	expectProblem(t, "key", box(m)+workload("web", "  nodeSelector: {\"a b\": x}\n"), "nodeSelector: invalid label: key")
	expectProblem(t, "value", box(m)+workload("web", "  nodePreference: {a: \"x y\"}\n"), "nodePreference: invalid label: value")
	job := box("    - {kind: CronJob, name: backup}\n") + strings.Replace(cronJob("backup", ""), "    image:", "    nodeSelector: {disk: ssd}\n    image:", 1)
	if _, err := Parse(strings.NewReader(job)); err != nil {
		t.Errorf("in a CronJob: %v", err)
	}
}

func TestModeGlobal(t *testing.T) {
	m := "    - {kind: Workload, name: web}\n"
	doc := func(extra string) string {
		return strings.Replace(box(m)+workload("web", extra), "  replicas: 2\n", "", 1)
	}
	b, err := Parse(strings.NewReader(doc("  mode: global\n")))
	if err != nil {
		t.Fatal(err)
	}
	s := b.Workloads[0].Spec
	s.Replicas = 3 // as the master stores it
	if _, scales := s.Autoscale(); !s.Global() || scales || s.ReplaceLost() {
		t.Errorf("global %v, scales %v, replaced when lost %v", s.Global(), scales, s.ReplaceLost())
	}
	for extra, want := range map[string]string{
		"  mode: all\n":                                   `mode "all" must be global`,
		"  mode: global\n  replicas: 2\n":                 "replicas cannot be set",
		"  mode: global\n  whenNodeLost: replace\n":       "whenNodeLost cannot be set",
		"  mode: global\n  nodePreference: {a: b}\n":      "nodePreference cannot be used",
		"  mode: global\n  scaling: {mode: horizontal}\n": "horizontal scaling cannot be used",
		"  mode: global\n  rollout: {maxSurge: 0}\n":      "cannot both be 0",
	} {
		expectProblem(t, extra, doc(extra), want)
	}
	job := box("    - {kind: CronJob, name: backup}\n") + strings.Replace(cronJob("backup", ""), "    image:", "    mode: global\n    image:", 1)
	expectProblem(t, "in a CronJob", job, "or mode")
}

func TestUDPServiceManifest(t *testing.T) {
	doc := func(services ...string) string {
		members, docs := "    - {kind: Workload, name: web}\n", workload("web", "")
		for i, s := range services {
			name := string(rune('a' + i))
			members += "    - {kind: Service, name: " + name + "}\n"
			docs += "---\n" + head + "kind: Service\nmetadata: {name: " + name + "}\nspec: {workload: web, port: 53, targetPort: 5353, " + s + "}\n"
		}
		return box(members) + docs
	}
	if _, err := Parse(strings.NewReader(doc("protocol: udp, type: NodePort, nodePort: 30053", "protocol: tcp, type: NodePort, nodePort: 30053", "protocol: udp, shareWith: [shop]"))); err != nil {
		t.Error(err)
	}
	expectProblem(t, "same port twice", doc("protocol: udp, type: NodePort, nodePort: 30053", "protocol: udp, type: NodePort, nodePort: 30053"), "nodePort 30053 is also used by")
	expectProblem(t, "http and tcp", doc("protocol: http, type: NodePort, nodePort: 30053", "protocol: tcp, type: NodePort, nodePort: 30053"), "nodePort 30053 is also used by")
	expectProblem(t, "host port", doc("protocol: udp, type: HostPort, hostPort: 53"), "does not work with type: HostPort")
	expectProblem(t, "unknown", doc("protocol: sctp"), "must be http, tcp, or udp")
	in := strings.Replace(doc("protocol: udp"), "    - {kind: Service, name: a}\n", "    - {kind: Service, name: a}\n    - {kind: Ingress, name: i}\n", 1) +
		"---\n" + head + "kind: Ingress\nmetadata: {name: i}\nspec: {host: a.example, path: /, service: a}\n"
	expectProblem(t, "ingress", in, "which an Ingress cannot route")
}

func TestIngressLimits(t *testing.T) {
	doc := func(limits string) string {
		return box("    - {kind: Workload, name: web}\n    - {kind: Service, name: web}\n    - {kind: Ingress, name: web}\n") + workload("web", "") +
			"---\n" + head + "kind: Service\nmetadata: {name: web}\nspec: {workload: web, protocol: http, port: 80, targetPort: 8080}\n" +
			"---\n" + head + "kind: Ingress\nmetadata: {name: web}\nspec: {host: web.lab.example, path: /, service: web, tlsRef: web-tls, limits: " + limits + "}\n"
	}
	for limits, want := range map[string]IngressLimits{
		"{requestsPerSecond: 20, burst: 100, requestsAtOnce: 50}": {20, 100, 50},
		"{requestsPerSecond: 1}":                                  {RequestsPerSecond: 1},
		"{requestsAtOnce: 1000000}":                               {RequestsAtOnce: 1000000},
	} {
		b, err := Parse(strings.NewReader(doc(limits)))
		if err != nil || b.Ingresses[0].Spec.Limits == nil || *b.Ingresses[0].Spec.Limits != want {
			t.Errorf("%s: %v", limits, err)
			continue
		}
		out, err := Render(b)
		if err != nil {
			t.Fatal(err)
		}
		if again, err := Parse(strings.NewReader(string(out))); err != nil || *again.Ingresses[0].Spec.Limits != want {
			t.Errorf("%s: rendered as %s, %v", limits, out, err)
		}
	}
	for limits, want := range map[string]string{
		"{}":                                "needs requestsPerSecond or requestsAtOnce",
		"{burst: 5}":                        "burst needs requestsPerSecond",
		"{requestsPerSecond: -1}":           "limits.requestsPerSecond must be",
		"{requestsAtOnce: 1000001}":         "limits.requestsAtOnce must be",
		"{requestsPerMinute: 5}":            "requestsPerMinute not found",
		"{requestsPerSecond: 5, burst: -1}": "limits.burst must be",
	} {
		expectProblem(t, limits, doc(limits), want)
	}
}

func TestNetworkGroup(t *testing.T) {
	doc := func(group string) string {
		return strings.Replace(everything, "networkGroup: shop", "networkGroup: "+group, 1)
	}
	if b := parse(t, doc("shop-production")); b.NetworkGroup != "shop-production" {
		t.Errorf("got %q", b.NetworkGroup)
	}
	for _, bad := range []string{"Shop", "'*'", "a.b", "-a", strings.Repeat("a", 64)} {
		if _, err := Parse(strings.NewReader(doc(bad))); err == nil || !strings.Contains(err.Error(), "networkGroup") {
			t.Errorf("%s: %v", bad, err)
		}
	}
}
