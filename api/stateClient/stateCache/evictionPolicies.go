package stateCache

import (
	"container/list"
	"math/rand"
)

/////// LRU EVICTION POLICY

type LRUEvictionPolicy[T comparable] struct {
	accessHistory *list.List // linked list for keys; new/recent keys in front
	keyHashmap map[T]*list.Element

}

func NewLRUEvictionPolicy[T comparable]() *LRUEvictionPolicy[T] {
	return &LRUEvictionPolicy[T]{
		accessHistory: list.New(),
		keyHashmap:    make(map[T]*list.Element),
	}
}

// defining interface functions for LRU

func (p *LRUEvictionPolicy[T]) OnInsert(key T) {
	elem, exists := p.keyHashmap[key]
	if !exists {  // if key not already in cache
		elem = p.accessHistory.PushFront(key) // add it and move it to the 
		p.keyHashmap[key] = elem
	} else {
		p.accessHistory.MoveToFront(elem) // if it already exists, move to front so we know it was most recently used
	}
}

func (p *LRUEvictionPolicy[T]) OnAccess(key T) {
	elem, exists := p.keyHashmap[key]   
	if exists {
		p.accessHistory.MoveToFront(elem)  // move accessed key to front of list (recently used)
	}
}

func (p *LRUEvictionPolicy[T]) OnDelete(key T) {
	if elem, exists := p.keyHashmap[key]; exists {
		p.accessHistory.Remove(elem)
		delete(p.keyHashmap, key) 		// delete from both accesHistory and lru tracking list
	}
}

func (p *LRUEvictionPolicy[T]) Reset() {
	p.accessHistory = list.New()
	p.keyHashmap = make(map[T]*list.Element)
}

func (p *LRUEvictionPolicy[T]) Size() int {
	return len(p.keyHashmap)
}

func (p *LRUEvictionPolicy[T]) Evict() (T, bool) {
	var empty T
	lruElem := p.accessHistory.Back() // least recently used is at the back of the linked list
	if lruElem == nil {
		return empty, false
	}

	evictKey := lruElem.Value.(T)
	p.accessHistory.Remove(lruElem)
	delete(p.keyHashmap, evictKey)

	return evictKey, true
}

///// RANDOM EVICTION POLICY

type RandomEvictionPolicy[T comparable] struct {
	keys map[T]struct{} 
}

func NewRandomEvictionPolicy[T comparable]() *RandomEvictionPolicy[T] {
	return &RandomEvictionPolicy[T]{
		keys: make(map[T]struct{}),
	}
}

func (p *RandomEvictionPolicy[T]) OnInsert(key T) {
	p.keys[key] = struct{}{}
}

func (p *RandomEvictionPolicy[T]) OnAccess(key T) { // doesn't really apply to random bc we're not tracking access history
}

func (p *RandomEvictionPolicy[T]) OnDelete(key T) {
	delete(p.keys, key)
}

func (p *RandomEvictionPolicy[T]) Reset() {
	p.keys = make(map[T]struct{})
}

func (p *RandomEvictionPolicy[T]) Size() int {
	return len(p.keys)
}

func (p *RandomEvictionPolicy[T]) Evict() (T, bool) {
	var empty T // filler if there's nothing to evict
	if len(p.keys) == 0 {
		return empty, false
	}
	keyList := make([]T, 0, len(p.keys)) // get list of keys; we'll use to pick key to evict
	for k := range p.keys {
		keyList = append(keyList, k)
	}
	randomIndex := rand.Intn(len(keyList))
	evictedKey := keyList[randomIndex] // use random index to select key

	delete(p.keys, evictedKey)
	return evictedKey, true
}


