package pool

import (
	"container/list"
	"time"
)

type binding struct {
	key, id string
	until   time.Time
}

type stickyLRU struct {
	order list.List
	byKey map[string]*list.Element
	ttl   time.Duration
	max   int
}

func (s *stickyLRU) get(key string, now time.Time) string {
	if e := s.byKey[key]; e != nil {
		b := e.Value.(*binding)
		if now.Before(b.until) {
			s.order.MoveToFront(e)
			return b.id
		}
		s.remove(e)
	}
	return ""
}

func (s *stickyLRU) set(key, id string, now time.Time) {
	if key == "" || s.max <= 0 || s.ttl <= 0 {
		return
	}
	until := now.Add(s.ttl)
	if e := s.byKey[key]; e != nil {
		b := e.Value.(*binding)
		b.id, b.until = id, until
		s.order.MoveToFront(e)
		return
	}
	if s.order.Len() == s.max {
		s.remove(s.order.Back())
	}
	s.byKey[key] = s.order.PushFront(&binding{key, id, until})
}

func (s *stickyLRU) remove(e *list.Element) {
	delete(s.byKey, e.Value.(*binding).key)
	s.order.Remove(e)
}
