package master

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/savana-id/kontiner/internal/hpa"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/quantity"
)

// AutoscalerCaller is the identity recorded on the revisions the horizontal
// autoscaler makes.
const AutoscalerCaller = "system:autoscaler"

// hpaKey names a workload in the Autoscaler's state and in metrics.
func hpaKey(box, workload string) string { return box + "/" + workload }

// hpaSpec is the autoscaler spec of a workload's scaling, defaults filled in.
func hpaSpec(s manifest.Scaling) hpa.Spec {
	return hpa.Spec{MinReplicas: s.MinReplicas, MaxReplicas: s.MaxReplicas, TargetCPUUtilization: s.TargetCPUUtilization}
}

// ScaleWorkloads runs one pass of the horizontal autoscaler: for every
// workload that has an Autoscaler or a scaling key (manifest.Bundle.Autoscale)
// it evaluates the CPU use the workers reported and, when the replica count should change, records it as a new
// revision of the Box through PatchWorkload, which only starts or stops
// instances.
//
// A Box with an operation in progress is skipped: the operation holds the
// Box's lock, and its instances are still changing. A CPU sample counts only
// when the worker reported it within HeartbeatGrace. Errors of one workload
// do not stop the others; they are returned together.
func (m *Master) ScaleWorkloads(now time.Time) error {
	if m.Autoscaler == nil {
		return nil
	}
	records, err := m.KV.List("boxes/")
	if err != nil {
		return err
	}
	open, err := m.OpenBoxes()
	if err != nil {
		return err
	}
	busy := map[string]bool{}
	for _, b := range open {
		busy[b] = true
	}
	all, _, err := m.assignments()
	if err != nil {
		return err
	}
	running := map[string][]Assignment{}
	for _, a := range all {
		if !a.Stop && a.Job == "" {
			k := hpaKey(a.Box, a.Workload)
			running[k] = append(running[k], a)
		}
	}

	keys := make([]string, 0, len(records))
	for k := range records {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	seen := map[string]bool{}
	var errs []error
	for _, k := range keys {
		var rec BoxRecord
		if err := json.Unmarshal(records[k].Value, &rec); err != nil {
			return err
		}
		for _, w := range rec.Bundle.Workloads {
			sc, ok := rec.Bundle.Autoscale(w)
			if !ok {
				continue
			}
			key := hpaKey(rec.Name, w.Name)
			seen[key] = true
			if busy[rec.Name] {
				continue
			}
			if err := m.scaleWorkload(rec, w, sc, running[key], now); err != nil {
				errs = append(errs, fmt.Errorf("autoscale %s: %w", key, err))
			}
		}
	}
	for _, s := range m.Autoscaler.Statuses() {
		if !seen[s.Workload] {
			m.Autoscaler.Forget(s.Workload)
		}
	}
	return errors.Join(errs...)
}

func (m *Master) scaleWorkload(rec BoxRecord, w manifest.Named[manifest.WorkloadSpec], sc manifest.Scaling, instances []Assignment, now time.Time) error {
	millis, err := quantity.ParseCPUMillis(w.Spec.Resources.Requests.CPU)
	if err != nil || millis <= 0 {
		return errors.New("scaling needs resources.requests.cpu")
	}
	in := hpa.Input{Now: now, Current: w.Spec.Replicas, RequestCores: float64(millis) / 1000, Placed: len(instances)}
	for _, a := range instances {
		r := hpa.Replica{InstanceID: a.InstanceID}
		if st := a.Status; st != nil && now.Sub(st.ReportedAt) <= HeartbeatGrace {
			r.Ready = st.Ready
			if st.CPUCores != nil {
				r.HasSample, r.UsedCores = true, *st.CPUCores
			}
		}
		in.Replicas = append(in.Replicas, r)
	}
	d, err := m.Autoscaler.Evaluate(hpaKey(rec.Name, w.Name), hpaSpec(sc), in)
	if err != nil || d.Desired == in.Current {
		return err
	}
	patch, _ := json.Marshal(map[string]int{"replicas": d.Desired})
	_, err = m.PatchWorkload(rec.Name, w.Name, patch, rec.Revision, autoscaleKey(rec, w.Name, d.Desired), AutoscalerCaller)
	if errors.Is(err, ErrStaleRevision) || errors.Is(err, operation.ErrTargetBusy) {
		return nil // the Box changed in between: the next pass sees the new revision
	}
	return err
}

// autoscaleKey makes a retried scale of the same revision to the same count
// one operation.
func autoscaleKey(rec BoxRecord, workload string, replicas int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s\x00%d", rec.Name, rec.Revision, workload, replicas)))
	return "autoscale-" + hex.EncodeToString(sum[:16])
}

// declaredReplicas is the replica count b declares for each workload.
func declaredReplicas(b *manifest.Bundle) map[string]int {
	out := make(map[string]int, len(b.Workloads))
	for _, w := range b.Workloads {
		if out[w.Name] = w.Spec.Replicas; w.Spec.Global() {
			out[w.Name] = 0 // a stored bundle has the number of nodes
		}
	}
	return out
}

// keepScaledReplicas returns b with the replica counts that prev was scaled
// to, for each workload whose declared replicas did not change since prev was
// applied: applying the same manifest again does not undo the scaling, while a
// changed replicas is the owner's decision and applies as given. An Autoscaler
// starts within its minimum and maximum, and 0 replicas stay 0.
//
// A workload that is not scaled any more keeps its count too, so that removing
// its Autoscaler stops nothing. held has those counts, for the next applies.
func keepScaledReplicas(prev BoxRecord, b *manifest.Bundle) (_ *manifest.Bundle, held map[string]int) {
	was := map[string]int{}
	for _, w := range prev.Bundle.Workloads {
		n, isHeld := prev.HeldReplicas[w.Name]
		if _, ok := prev.Bundle.Autoscale(w); ok || isHeld && n == w.Spec.Replicas {
			was[w.Name] = w.Spec.Replicas
		}
	}
	out := *b
	out.Workloads = slices.Clone(b.Workloads)
	for i, w := range b.Workloads {
		n := w.Spec.Replicas
		if n == 0 || len(w.Spec.Volumes) > 0 {
			continue
		}
		before, ok := was[w.Name]
		declared, known := prev.DeclaredReplicas[w.Name]
		kept := ok && known && declared == n
		if kept {
			n = before
		}
		sc, scales := b.Autoscale(w)
		_, own := b.Autoscaler(w.Name)
		if scales && (kept || own) {
			n = max(sc.MinReplicas, min(sc.MaxReplicas, n))
		}
		if !scales && n != w.Spec.Replicas {
			if held == nil {
				held = map[string]int{}
			}
			held[w.Name] = n
		}
		out.Workloads[i].Spec.Replicas = n
	}
	return &out, held
}

// scalingWarnings names the workloads that scale without being told to.
func scalingWarnings(b *manifest.Bundle) []string {
	var out []string
	for _, w := range b.Workloads {
		if _, ok := b.Autoscaler(w.Name); ok || w.Spec.Scaling != (manifest.Scaling{}) {
			continue
		}
		if sc, ok := w.Spec.Autoscale(); ok {
			out = append(out, fmt.Sprintf("workload %s scales between %d and %d replicas by default, until the Box is next applied: add an Autoscaler to keep it",
				w.Name, sc.MinReplicas, sc.MaxReplicas))
		}
	}
	return out
}
