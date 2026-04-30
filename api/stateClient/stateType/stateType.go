package stateType

import (
	"reflect"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/network"
)

// StateType interface is exposed to users when defining the dataflow:
// 1. ValueState[V tuple.Tuple]: a single value of type V
// 2. ListState[V tuple.Tuple]: a list of values of type V

// APIs defined in StateType are only for internal use by the system. Users
// should only interact with the state through the APIs defined in ValueState
// and ListState, which are not interface methods but regular struct methods.
// This is to ensure that users can only call the APIs that are relevant to the
// specific state type they are using
// TODO: restrict users from calling StateType APIs
type StateType interface {
	// Allocate an empty state instance
	New() StateType

	// Initialize the state by deserializing raw bytes
	Deserialize(network.TupleDecoder, []byte)

	// Serialize the full state into bytes
	Serialize(network.TupleSizer, network.TupleEncoder) []byte

	// [ListState] Serialize the incremental state into bytes
	SerializeInc(network.TupleSizer, network.TupleEncoder) []byte

	// Deep copy from another state instance
	CopyFrom(StateType)

	// Check if the state has been updated for flush
	IsUpdated() bool

	// Check if the state has value (not empty state)
	HasValue() bool

	// Check if the state is marked for deletion
	IsDeleted() bool

	// [ListState] Check if the state update contains append
	IsAppended() bool

	// MarkClean resets the dirty flags after a successful flush.
	// This is used by cross-batch caching to prevent repeated flushing.
	MarkClean()

	// Codec utils
	GetTupleEncoder() network.TupleEncoder
	GetTupleDecoder() network.TupleDecoder
	GetTupleSizer() network.TupleSizer
}

// Common struct for all state types
type StateTypeBase[V tuple.Tuple] struct {
	// Flag to indicate if this is an empty state
	// This is exposed to users when Get() is called to indicate if the state
	// originally has value in state service
	hasValue bool

	// If the state has been updated, it indicates the state value needs to be
	// fully flushed (overwrite) to the state service
	updated bool

	// If the state should be deleted from the state service
	// This is set upon Clear(). At Flush, if this is true, the state will be
	// deleted from state service
	deleted bool
}

/******************************************************************************
				StateType API for users (not interface method)
******************************************************************************/

// Label the state as to be deleted - deletion will be performed at Flush()
func (s *StateTypeBase[V]) Clear() {
	s.deleted = true
}

/******************************************************************************
					    StateType API for internal use
******************************************************************************/

// Check if the state has been updated since initialization
func (s *StateTypeBase[V]) IsUpdated() bool {
	return s.updated
}

// Check if the state update has append. This can only be true for ListState
func (s *StateTypeBase[V]) IsAppended() bool {
	return false
}

// Check if the state has value (not empty state)
func (s *StateTypeBase[V]) HasValue() bool {
	return s.hasValue
}

// Check if the state is marked for deletion
func (s *StateTypeBase[V]) IsDeleted() bool {
	return s.deleted
}

// Create the tuple encoder
func (s *StateTypeBase[V]) GetTupleEncoder() network.TupleEncoder {
	var tuple V
	return network.CreateEncoder(reflect.TypeOf(tuple).Elem())
}

// Create the tuple decoder
func (s *StateTypeBase[V]) GetTupleDecoder() network.TupleDecoder {
	var tuple V
	return network.CreateDecoder(reflect.TypeOf(tuple).Elem())
}

// Create the tuple sizer
func (s *StateTypeBase[V]) GetTupleSizer() network.TupleSizer {
	var tuple V
	return network.CreateSizer(reflect.TypeOf(tuple).Elem())
}

func (s *StateTypeBase[V]) MarkClean() {
	s.updated = false
	s.deleted = false
}
