package disc

import (
	"context"
	"maps"
	"slices"
	"sync"
)

// Static serves an in-process directory. Its zero value is an empty directory.
type Static struct {
	mu       sync.Mutex
	services map[string]*snapshot
}

// A watcher walks the revisions for its service in order. Closing changed
// publishes next to every watcher, including one still delivering a snapshot.
type snapshot struct {
	instances []Instance
	changed   chan struct{}
	next      *snapshot
}

// NewStatic creates a directory populated with the supplied instances.
func NewStatic(instances ...Instance) *Static {
	s := new(Static)
	for _, inst := range cloneInstances(instances) {
		current := s.current(inst.Service)
		current.instances = append(current.instances, inst)
	}
	return s
}

func (s *Static) current(service string) *snapshot {
	if s.services == nil {
		s.services = make(map[string]*snapshot)
	}
	if s.services[service] == nil {
		s.services[service] = &snapshot{changed: make(chan struct{})}
	}
	return s.services[service]
}

// Set replaces a service's instances and wakes all its watchers.
// Set(service) publishes an empty list.
func (s *Static) Set(service string, instances ...Instance) {
	instances = cloneInstances(instances)
	for i := range instances {
		instances[i].Service = service
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.current(service)
	if slices.EqualFunc(current.instances, instances, func(a, b Instance) bool {
		return a.ID == b.ID && a.Service == b.Service && a.Addr == b.Addr && maps.Equal(a.Meta, b.Meta)
	}) {
		return
	}
	next := &snapshot{instances: instances, changed: make(chan struct{})}
	current.next = next
	s.services[service] = next
	close(current.changed)
}

// Watch delivers the current list and every replacement until ctx ends.
func (s *Static) Watch(ctx context.Context, service string, update func([]Instance)) error {
	s.mu.Lock()
	current := s.current(service)
	s.mu.Unlock()
	for ctx.Err() == nil {
		update(cloneInstances(current.instances))
		select {
		case <-ctx.Done():
		case <-current.changed:
			current = current.next
		}
	}
	return ctx.Err()
}
