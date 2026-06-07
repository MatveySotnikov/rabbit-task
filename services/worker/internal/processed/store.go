package processed

import "sync"

// Store хранит идентификаторы уже обработанных сообщений.
type Store struct {
	mu    sync.Mutex
	items map[string]bool
}

func NewStore() *Store {
	return &Store{items: make(map[string]bool)}
}

func (s *Store) Exists(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.items[id]
}

func (s *Store) MarkDone(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[id] = true
}
