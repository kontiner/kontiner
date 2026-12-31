package manifest

import (
	"fmt"
	"slices"
	"strings"

	"github.com/savana-id/kontiner/internal/hpa"
)

// AutoscalerSpec changes the replicas of a Workload of the same Box, between
// a minimum and a maximum, by its CPU use.
type AutoscalerSpec struct {
	Workload    string `yaml:"workload" json:"workload"`
	MinReplicas int    `yaml:"minReplicas" json:"minReplicas"`
	MaxReplicas int    `yaml:"maxReplicas" json:"maxReplicas"`
	// TargetCPUUtilization is the CPU use to keep, as a fraction of the CPU
	// request; 0 is DefaultTargetCPUUtilization.
	TargetCPUUtilization float64 `yaml:"targetCPUUtilization,omitempty" json:"targetCPUUtilization,omitempty"`
}

// Autoscaler returns the Autoscaler of a workload, if it has one.
func (b *Bundle) Autoscaler(workload string) (Named[AutoscalerSpec], bool) {
	i := slices.IndexFunc(b.Autoscalers, func(a Named[AutoscalerSpec]) bool { return a.Spec.Workload == workload })
	if i < 0 {
		return Named[AutoscalerSpec]{}, false
	}
	return b.Autoscalers[i], true
}

// Autoscale returns how the replicas of w, a workload of b, are scaled, and
// whether they are: by its Autoscaler, or by its scaling key. An Autoscaler
// leaves a workload with 0 replicas stopped.
func (b *Bundle) Autoscale(w Named[WorkloadSpec]) (Scaling, bool) {
	a, ok := b.Autoscaler(w.Name)
	if !ok {
		return w.Spec.Autoscale()
	}
	sc := Scaling{Mode: "horizontal", MinReplicas: a.Spec.MinReplicas, MaxReplicas: a.Spec.MaxReplicas, TargetCPUUtilization: a.Spec.TargetCPUUtilization}
	if sc.TargetCPUUtilization == 0 {
		sc.TargetCPUUtilization = DefaultTargetCPUUtilization
	}
	return sc, w.Spec.Replicas > 0
}

// Fixed reports whether the scaling key asks for no scaling.
func (s WorkloadSpec) Fixed() bool { return s.Scaling == Scaling{} || s.Scaling.Mode == "manual" }

// WithoutDefaultScaling returns b with mode manual for each workload that has
// neither an Autoscaler nor a scaling key. Such a workload used to scale by
// default. It goes on in a Box that was recorded that way, until an apply.
func (b *Bundle) WithoutDefaultScaling() *Bundle {
	return b.eachDefault(func(out *Bundle, i int) { out.Workloads[i].Spec.Scaling.Mode = "manual" })
}

// WithDefaultScalingDeclared returns b with an Autoscaler for each workload
// that scales by default, so that an apply of it changes no scaling.
func (b *Bundle) WithDefaultScalingDeclared() *Bundle {
	return b.eachDefault(func(out *Bundle, i int) {
		w := out.Workloads[i]
		if sc, ok := w.Spec.Autoscale(); ok {
			out.Members = append(slices.Clip(out.Members), Member{Kind: "Autoscaler", Name: w.Name})
			out.Autoscalers = append(slices.Clip(out.Autoscalers), Named[AutoscalerSpec]{w.Name, autoscalerOf(w.Name, sc)})
		}
	})
}

func (b *Bundle) eachDefault(f func(out *Bundle, i int)) *Bundle {
	out := *b
	out.Workloads = slices.Clone(b.Workloads)
	for i, w := range b.Workloads {
		if _, ok := b.Autoscaler(w.Name); !ok && w.Spec.Scaling == (Scaling{}) {
			f(&out, i)
		}
	}
	return &out
}

func autoscalerOf(workload string, sc Scaling) AutoscalerSpec {
	a := AutoscalerSpec{Workload: workload, MinReplicas: sc.MinReplicas, MaxReplicas: sc.MaxReplicas}
	if sc.TargetCPUUtilization != DefaultTargetCPUUtilization {
		a.TargetCPUUtilization = sc.TargetCPUUtilization
	}
	return a
}

func validateAutoscalers(b *Bundle, p *problems) {
	by := map[string]string{}
	for _, a := range b.Autoscalers {
		at, s := fmt.Sprintf("Autoscaler %q", a.Name), a.Spec
		if s.MinReplicas == 0 || s.MaxReplicas == 0 {
			p.add(at, "minReplicas and maxReplicas are required, and at least 1")
		} else if err := (hpa.Spec{MinReplicas: s.MinReplicas, MaxReplicas: s.MaxReplicas, TargetCPUUtilization: DefaultTargetCPUUtilization}).Validate(0); err != nil {
			p.add(at, "%s", strings.TrimPrefix(err.Error(), "hpa: "))
		}
		if t := s.TargetCPUUtilization; t != 0 && !(t > 0 && t <= 10) {
			p.add(at, "targetCPUUtilization must be above 0 and at most 10, such as 0.7 for 70%% of the CPU request")
		}
		i := slices.IndexFunc(b.Workloads, func(w Named[WorkloadSpec]) bool { return w.Name == s.Workload })
		if i < 0 {
			p.add(at, "workload %q is not in this Box", s.Workload)
			continue
		}
		if other := by[s.Workload]; other != "" {
			p.add(at, "Workload %q already has Autoscaler %q", s.Workload, other)
			continue
		}
		by[s.Workload] = a.Name
		w := b.Workloads[i].Spec
		if _, agent := b.Agent(s.Workload); agent {
			p.add(at, "Workload %q is the agent of a plugin", s.Workload)
		}
		if len(w.Volumes) > 0 {
			p.add(at, "Workload %q has volumes, so it cannot have more than one replica", s.Workload)
		}
		if w.Global() {
			p.add(at, "Workload %q has mode global: the nodes decide the number of instances", s.Workload)
		}
		if w.Resources.Requests.CPU == "" {
			p.add(at, "Workload %q needs resources.requests.cpu: utilization is relative to it", s.Workload)
		}
		if w.Scaling != (Scaling{}) {
			p.add(at, "Workload %q also has a scaling key: remove that", s.Workload)
		}
		if u := w.Rollout.Unavailable(); s.MinReplicas > 0 && u > s.MinReplicas {
			p.add(at, "rollout.maxUnavailable of Workload %q must not exceed minReplicas", s.Workload)
		}
	}
}

func scalingWarnings(b *Bundle) []string {
	var out []string
	for _, w := range b.Workloads {
		sc := w.Spec.Scaling
		switch {
		case sc == (Scaling{}):
			if a, ok := b.Autoscaler(w.Name); ok && w.Spec.Replicas == 0 {
				out = append(out, fmt.Sprintf("Workload %q has replicas 0, so it is stopped, and Autoscaler %q does not start it", w.Name, a.Name))
			}
		case sc.Mode == "manual":
			out = append(out, fmt.Sprintf("Workload %q: the scaling key goes away. Remove it: without an Autoscaler, replicas is the count", w.Name))
		case sc.Mode == "verticalRecommend":
			out = append(out, fmt.Sprintf("Workload %q: the scaling key goes away. Remove it: recommendations are for every workload now", w.Name))
		default:
			sc, _ = w.Spec.Autoscale()
			a := autoscalerOf(w.Name, sc)
			doc := fmt.Sprintf("{workload: %s, minReplicas: %d, maxReplicas: %d", a.Workload, a.MinReplicas, a.MaxReplicas)
			if a.TargetCPUUtilization != 0 {
				doc += fmt.Sprintf(", targetCPUUtilization: %v", a.TargetCPUUtilization)
			}
			out = append(out, fmt.Sprintf("Workload %q: the scaling key goes away. Remove it, list {kind: Autoscaler, name: %s} in the members of the Box, and add:\n"+
				"---\napiVersion: %s\nkind: Autoscaler\nmetadata: {name: %s}\nspec: %s}", w.Name, w.Name, APIVersion, w.Name, doc))
		}
	}
	return out
}
