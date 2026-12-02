package proxy

import (
	"slices"

	"factorypool/internal/store"
)

// ModelMap is an immutable snapshot of the configured model mappings.
type ModelMap struct {
	byAlias     map[string]string
	upstreamIDs map[string]struct{}
	listed      []string
}

func NewModelMap(rows []store.ModelRow) *ModelMap {
	m := &ModelMap{
		byAlias:     make(map[string]string, len(rows)),
		upstreamIDs: make(map[string]struct{}, len(rows)),
	}
	for _, row := range rows {
		m.byAlias[row.Alias] = row.Upstream
		m.upstreamIDs[row.Upstream] = struct{}{}
		if row.Listed {
			m.listed = append(m.listed, row.Alias)
		}
	}
	return m
}

func (m *ModelMap) Resolve(name string) (upstream string, ok bool) {
	if upstream, ok := m.byAlias[name]; ok {
		return upstream, true
	}
	if _, ok := m.upstreamIDs[name]; ok {
		return name, true
	}
	return "", false
}

func (m *ModelMap) Listed() []string { return slices.Clone(m.listed) }
