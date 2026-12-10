package reconcile

import "container/list"

// etagCache holds the last fully applied ETag per request path and
// selector set, least recently used first out.
type etagCache struct {
	max   int
	order *list.List // front is most recent; values are *etagEntry
	byKey map[string]*list.Element
}

type etagEntry struct {
	key, tag string
}

func newETagCache(max int) *etagCache {
	return &etagCache{max: max, order: list.New(), byKey: map[string]*list.Element{}}
}

func etagKey(path, sig string) string { return path + " " + sig }

func (c *etagCache) get(path, sig string) (string, bool) {
	el, ok := c.byKey[etagKey(path, sig)]
	if !ok {
		return "", false
	}
	c.order.MoveToFront(el)
	return el.Value.(*etagEntry).tag, true
}

func (c *etagCache) put(path, sig, tag string) {
	k := etagKey(path, sig)
	if el, ok := c.byKey[k]; ok {
		el.Value.(*etagEntry).tag = tag
		c.order.MoveToFront(el)
		return
	}
	c.byKey[k] = c.order.PushFront(&etagEntry{key: k, tag: tag})
	for c.order.Len() > c.max {
		old := c.order.Back()
		c.order.Remove(old)
		delete(c.byKey, old.Value.(*etagEntry).key)
	}
}

func (c *etagCache) len() int { return c.order.Len() }
