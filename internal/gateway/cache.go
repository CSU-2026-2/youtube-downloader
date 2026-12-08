package gateway

import (
	"sync"
	"time"
)

type jobCache struct {
	mu    sync.Mutex
	ttl   time.Duration
	max   int
	items map[string]cachedJob
	now   func() time.Time
}

type cachedJob struct {
	job Job
	at  time.Time
}

func newJobCache(max int, ttl time.Duration) *jobCache {
	return &jobCache{ttl: ttl, max: max, items: make(map[string]cachedJob), now: time.Now}
}

func key(owner, id string) string { return owner + "/" + id }

func (c *jobCache) put(owner string, j Job) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if len(c.items) >= c.max {
		for k, v := range c.items {
			if now.Sub(v.at) > c.ttl {
				delete(c.items, k)
			}
		}
		for k := range c.items {
			if len(c.items) < c.max/2 {
				break
			}
			delete(c.items, k)
		}
	}
	c.items[key(owner, j.ID)] = cachedJob{job: j, at: now}
}

func (c *jobCache) get(owner, id string) (Job, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.items[key(owner, id)]
	if !ok || c.now().Sub(v.at) > c.ttl {
		return Job{}, false
	}
	return v.job, true
}
