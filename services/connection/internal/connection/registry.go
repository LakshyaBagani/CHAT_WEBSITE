package connection

import (
	"maps"
	"slices"
	"sync"
)

// Registry has the connections of this server.
type Registry struct {
	limit int

	mu       sync.Mutex
	admitted int // includes sockets that are still being opened
	draining bool
	empty    chan struct{} // closed when draining and nothing is left
	byID     map[ConnID]*Conn
	byDevice map[DeviceID]*Conn // the newest one that said hello
}

// NewRegistry makes a registry for at most limit connections.
func NewRegistry(limit int) *Registry {
	return &Registry{
		limit: limit, empty: make(chan struct{}),
		byID: map[ConnID]*Conn{}, byDevice: map[DeviceID]*Conn{},
	}
}

// admit reserves a place for a new connection. If it returns true, leave must
// be called when the connection has ended.
func (r *Registry) admit() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.draining || r.admitted >= r.limit {
		return false
	}
	r.admitted++
	return true
}

func (r *Registry) leave() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.admitted--
	if r.draining && r.admitted == 0 {
		close(r.empty)
	}
}

// add makes the connection known. It is false when the server is stopping.
func (r *Registry) add(c *Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.draining {
		return false
	}
	r.byID[c.id] = c
	return true
}

// claim makes c the connection of its device, and returns the one before.
func (r *Registry) claim(c *Conn) (replaced *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	replaced = r.byDevice[c.who.Device]
	r.byDevice[c.who.Device] = c
	return replaced
}

// remove forgets c. A newer connection of the same device stays.
func (r *Registry) remove(c *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byID, c.id)
	if r.byDevice[c.who.Device] == c {
		delete(r.byDevice, c.who.Device)
	}
}

func (r *Registry) conn(id ConnID) *Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byID[id]
}

func (r *Registry) device(id DeviceID) *Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byDevice[id]
}

// devices returns the connection of each device.
func (r *Registry) devices() []*Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Collect(maps.Values(r.byDevice))
}

// drain refuses new connections from now on and returns all that are left.
func (r *Registry) drain() []*Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.draining {
		r.draining = true
		if r.admitted == 0 {
			close(r.empty)
		}
	}
	return slices.Collect(maps.Values(r.byID))
}
