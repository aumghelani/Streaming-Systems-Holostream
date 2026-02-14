package state

// Type of state:
// 1. SimpleState: state for regular stateful operators
// 2. WindowState: state for window operators - key is re-formatted as
// user-defined Key + windowStart to identify windows
type StateType int

const (
	SimpleState StateType = iota
	WindowState
	ListState
)
