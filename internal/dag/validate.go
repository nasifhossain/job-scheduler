// Package dag validates task dependency graphs at submission time.
package dag

import "fmt"

// TaskSpec is the minimal shape needed to validate a submitted graph.
type TaskSpec struct {
	Key       string
	DependsOn []string
}

// Validate rejects duplicate task keys, dependencies on unknown tasks,
// self-dependencies, and cycles. It does not compute a topological order —
// task readiness is event-driven at runtime, not precomputed here.
func Validate(tasks []TaskSpec) error {
	seen := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		if t.Key == "" {
			return fmt.Errorf("task_key must not be empty")
		}
		if seen[t.Key] {
			return fmt.Errorf("duplicate task_key %q", t.Key)
		}
		seen[t.Key] = true
	}

	indegree := make(map[string]int, len(tasks))
	children := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		indegree[t.Key] = len(t.DependsOn)
		for _, dep := range t.DependsOn {
			if dep == t.Key {
				return fmt.Errorf("task %q cannot depend on itself", t.Key)
			}
			if !seen[dep] {
				return fmt.Errorf("task %q depends on unknown task %q", t.Key, dep)
			}
			children[dep] = append(children[dep], t.Key)
		}
	}

	queue := make([]string, 0, len(tasks))
	for key, d := range indegree {
		if d == 0 {
			queue = append(queue, key)
		}
	}

	visited := 0
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		visited++
		for _, c := range children[n] {
			indegree[c]--
			if indegree[c] == 0 {
				queue = append(queue, c)
			}
		}
	}

	if visited != len(tasks) {
		return fmt.Errorf("dependency graph contains a cycle")
	}
	return nil
}
