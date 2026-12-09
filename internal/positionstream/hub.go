package positionstream

import (
	"errors"
	"fmt"
	"sync"

	"github.com/NorseSway6/template.git/internal/domain/trip"
)

var ErrClosed = errors.New("position stream hub is closed")

// Hub представляет потоковую шину для публикации и подписки на позиции поездок.
type Hub struct {
	mu     sync.Mutex
	trips  map[string]*tripState
	closed bool
	buffer int
}

// tripState представляет состояние подписки на позиции конкретной поездки.
type tripState struct {
	mu          sync.Mutex
	refs        int
	closed      bool
	subscribers map[*subscriber]struct{}
}

// subscriber представляет подписчика на позиции поездки.
type subscriber struct {
	positions chan *trip.Position
	overflow  chan struct{}
}

// Subscription представляет подписку на поток позиций поездки.
type Subscription struct {
	Positions <-chan *trip.Position
	Overflow  <-chan struct{}

	hub    *Hub
	tripID string
	state  *tripState
	sub    *subscriber
	once   sync.Once
}

// New создает новый экземпляр Hub.
func New() *Hub {
	return &Hub{trips: make(map[string]*tripState), buffer: 16}
}

// Subscribe подписывает на поток позиций для указанного tripID.
func (h *Hub) Subscribe(tripID string) (*Subscription, error) {
	if tripID == "" {
		return nil, fmt.Errorf("trip ID is required")
	}
	state, err := h.acquire(tripID)
	if err != nil {
		return nil, err
	}
	state.mu.Lock()
	if state.closed {
		state.mu.Unlock()
		h.release(tripID, state)
		return nil, fmt.Errorf("trip %s position stream is closed", tripID)
	}
	sub := &subscriber{
		positions: make(chan *trip.Position, h.buffer),
		overflow:  make(chan struct{}),
	}
	state.subscribers[sub] = struct{}{}
	state.mu.Unlock()

	return &Subscription{
		Positions: sub.positions,
		Overflow:  sub.overflow,
		hub:       h,
		tripID:    tripID,
		state:     state,
		sub:       sub,
	}, nil
}

// Publish публикует позицию в поток для указанного tripID и уведомляет всех подписчиков.
func (h *Hub) Publish(position *trip.Position) {
	if position == nil {
		return
	}
	state, err := h.acquire(position.TripID)
	if err != nil {
		return
	}
	var dropped int
	state.mu.Lock()
	if !state.closed {
		for sub := range state.subscribers {
			select {
			case sub.positions <- position:
			default:
				delete(state.subscribers, sub)
				close(sub.overflow)
				close(sub.positions)
				dropped++
			}
		}
	}
	state.mu.Unlock()
	for range dropped {
		h.release(position.TripID, state)
	}
	h.release(position.TripID, state)
}

// CloseTrip закрывает поток позиций для указанного tripID и уведомляет всех подписчиков о закрытии.
func (h *Hub) CloseTrip(tripID string) {
	state, err := h.acquire(tripID)
	if err != nil {
		return
	}
	var closed int
	state.mu.Lock()
	if !state.closed {
		state.closed = true
		for sub := range state.subscribers {
			delete(state.subscribers, sub)
			close(sub.positions)
			closed++
		}
	}
	state.mu.Unlock()
	for range closed {
		h.release(tripID, state)
	}
	h.release(tripID, state)
}

// Close закрывает Hub и уведомляет всех подписчиков о закрытии потоков позиций.
func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	states := make(map[string]*tripState, len(h.trips))
	for tripID, state := range h.trips {
		state.refs++
		states[tripID] = state
	}
	h.mu.Unlock()

	for tripID, state := range states {
		var closed int
		state.mu.Lock()
		if !state.closed {
			state.closed = true
			for sub := range state.subscribers {
				delete(state.subscribers, sub)
				close(sub.positions)
				closed++
			}
		}
		state.mu.Unlock()
		for range closed {
			h.release(tripID, state)
		}
		h.release(tripID, state)
	}
}

// Close закрывает подписку и уведомляет Hub о прекращении подписки на поток позиций.
func (s *Subscription) Close() {
	s.once.Do(func() {
		s.state.mu.Lock()
		_, exists := s.state.subscribers[s.sub]
		if exists {
			delete(s.state.subscribers, s.sub)
			close(s.sub.positions)
		}
		s.state.mu.Unlock()
		if exists {
			s.hub.release(s.tripID, s.state)
		}
	})
}

// acquire получает или создает состояние подписки на позиции для указанного tripID и увеличивает счетчик ссылок.
func (h *Hub) acquire(tripID string) (*tripState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}
	state := h.trips[tripID]
	if state == nil {
		state = &tripState{subscribers: make(map[*subscriber]struct{})}
		h.trips[tripID] = state
	}
	state.refs++
	return state, nil
}

// release уменьшает счетчик ссылок на состояние подписки на позиции для указанного tripID и удаляет его из Hub, если счетчик ссылок равен нулю.
func (h *Hub) release(tripID string, state *tripState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state.refs--
	if state.refs == 0 && h.trips[tripID] == state {
		delete(h.trips, tripID)
	}
}
