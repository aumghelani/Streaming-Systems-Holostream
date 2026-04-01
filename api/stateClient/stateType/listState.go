package stateType

import (
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/network"
)

// ListState is a StateType that holds a list of tuples. It supports both full
// updates (replacing the entire list) and incremental updates (appending to the
// list). If only append operations are performed, ListState should optimize
// serialization by only serializing the new appended elements instead of the
// entire list.

type ListState[V tuple.Tuple] struct {
	*StateTypeBase[V]

	/*
		Similar to ValueState, ListState maintains metadata to indicate if the
		state (i) is empty, (ii) has been updated, and (iii) has been deleted.
		These flags determine the behavior of the state during user API calls
		and serialization. Besides these common metadata, ListState also tracks
		(iv) whether all updates were append operations, which can be used for
		optimization at the serialization stage - if all updates are appends,
		we can choose to only serialize the new appended elements instead of the
		entire list. You should define any additional required metadata to track
		the type of updates and support append-only serialization optimization.
	*/

	// TODO: your code here

	// fullList for full updates, incrementalList for appending to list
	fullList        []V
	incrementalList []V
}

var _ StateType = (*ListState[tuple.Tuple])(nil)

/******************************************************************************
				ListState API for users (not interface method)
******************************************************************************/

// Create a new ListState instance with initial values. Creating a new instance
// by user is always considered as an update that needs to be eventually flushed
func NewListState[V tuple.Tuple](vals []V) *ListState[V] {

	// TODO: your code here

	// initialize new ListState instance
	state := &ListState[V]{
		StateTypeBase: &StateTypeBase[V]{
			hasValue: len(vals) != 0,
			// always consider as an update to eventually flush
			updated: true,
			deleted: false,
		},
		fullList:        vals,
		incrementalList: nil,
	}

	return state
}

// Get the full list of values
func (v *ListState[V]) Get() []V {

	// TODO: your code here
	if !v.hasValue {
		return []V{}
	} else {
		return v.fullList
	}

}

// Overwrite the list with new values
// Notes on user required behaviors: if users directly update the list returned
// by Get(), the system will not be able to track the update and thus will not
// flush the updated state to the state service. Therefore, users must call
// Update() after modifying the list to ensure the update is tracked and flushed
func (v *ListState[V]) Update(vals []V) {

	// TODO: your code here
	v.fullList = vals
	v.hasValue = len(vals) != 0
	v.updated = true
	v.incrementalList = nil
}

// Append a new value to the list
// Notes on user required behaviors: if users directly append to the list
// returned by Get(), Update() must be called to ensure the update is tracked.
// However, this append won't be recognized as an incremental update with append
// -only optimizations. Users must call Add()/AddAll() to ensure the append is
// tracked as incremental updates
func (v *ListState[V]) Add(val V) {

	// TODO: your code here
	v.fullList = append(v.fullList, val)
	v.hasValue = true
	v.incrementalList = append(v.incrementalList, val)
}

// Append multiple values to the list
func (v *ListState[V]) AddAll(vals []V) {

	// TODO: your code here
	for _, item := range vals {
		v.Add(item)
	}
}

/******************************************************************************
			    Implement StateType interface for internal use
******************************************************************************/

// Allocate an empty ListState instance (no initial values). This is a struct
// method instead of a instance method because it's used for allocating new
// instances based on an existing instance
func (v *ListState[V]) New() StateType {

	// TODO: your code here
	emptyState := &ListState[V]{
		StateTypeBase:   &StateTypeBase[V]{},
		fullList:        []V{},
		incrementalList: nil,
	}

	return emptyState
}

// Check if there is any append operation (Add/AddAll) in the update
func (v *ListState[V]) IsAppended() bool {

	// TODO: your code here
	return len(v.incrementalList) > 0
}

// Self initialization by deserializing from raw bytes. tupleDecoder func is
// provided to decode single tuples
func (v *ListState[V]) Deserialize(
	tupleDecoder network.TupleDecoder,
	stateInBytes []byte,
) {

	// TODO: your code here

	// init empty list and offset
	v.fullList = []V{}
	offset := 0

	// Read tuples until entire buffer is consumed
	for offset < len(stateInBytes) {
		// create new tuple instance to decode into
		var zeroVal V
		newInstance := zeroVal.New()
		tuple := newInstance.(V)

		// create temp buffer, copy remaining bytes
		remainingBytes := len(stateInBytes) - offset
		tempBuffer := make([]byte, remainingBytes)
		for i := 0; i < remainingBytes; i++ {
			tempBuffer[i] = stateInBytes[offset+i]
		}

		// decode tuple from the temporary buffer
		bytesRead, err := tupleDecoder(tuple, tempBuffer)
		if err != nil {
			//panic("error in tuple decoding!")
			print("error in tuple decoding!")

		}

		// add decoded tuple to list and update offset
		v.fullList = append(v.fullList, tuple)
		offset += bytesRead
	}

	// Update hasValue flag
	v.hasValue = len(v.fullList) > 0
}

// helper function to serialize any list of tuples
// (we can pass in fullList for full, incrementalList for Serializing only the incremental update)
func (v *ListState[V]) serializeList(
	list []V,
	tupleSizer network.TupleSizer,
	tupleEncoder network.TupleEncoder,
) []byte {
	// Calculate total size needed
	totalSize := 0
	for i := 0; i < len(list); i++ {
		tuple := list[i]
		// Add up sizes of single tuples by calling tupleSizer
		totalSize += tupleSizer(tuple)
	}

	buffer := make([]byte, totalSize)

	// Encode each tuple into buffer
	offset := 0
	for i := 0; i < len(list); i++ {
		tuple := list[i]

		tupleSize := tupleSizer(tuple)
		tempBuffer := make([]byte, totalSize-offset)
		tupleEncoder(tuple, tempBuffer) // Returns the # of bytes used

		for j := 0; j < tupleSize; j++ {
			buffer[offset+j] = tempBuffer[j]
		}
		offset += tupleSize
	}

	return buffer
}

// Serialize self into bytes. tupleSizer and tupleEncoder funcs are provided to
// serialize single tuples and calculate their sizes for serialization
func (v *ListState[V]) Serialize(
	tupleSizer network.TupleSizer,
	tupleEncoder network.TupleEncoder,
) []byte {

	// TODO: your code here
	// calling helper with fullList as parameter
	return v.serializeList(v.fullList, tupleSizer, tupleEncoder)
}

// Serialize only the incremental update (newly appended elements) into bytes.
// This is used only when the state update is append-only (e.g. IsAppended() ==
// true and IsUpdated() == false)
func (v *ListState[V]) SerializeInc(
	tupleSizer network.TupleSizer,
	tupleEncoder network.TupleEncoder,
) []byte {

	// TODO: your code here

	// calling helper with incrementalList as parameter
	return v.serializeList(v.incrementalList, tupleSizer, tupleEncoder)
}

// Self setup by deep copy another ListState instance
func (v *ListState[V]) CopyFrom(other StateType) {

	// TODO: your code here

	// Try to convert other to concrete type *ListState[V] for typecheck
	otherListState, ok := other.(*ListState[V])
	if !ok {
		print("Incorrect type. The other instance is not a ListState")
		return
	}

	// prevent copying from yourself
	if v == otherListState {
		return
	}

	// loop and copy over the fullList
	v.fullList = make([]V, len(otherListState.fullList))

	for i := 0; i < len(otherListState.fullList); i++ {
		v.fullList[i] = otherListState.fullList[i]
	}

	// loop and copy over incremental list
	if len(otherListState.incrementalList) != 0 {

		v.incrementalList = make([]V, len(otherListState.incrementalList))

		for i := 0; i < len(otherListState.incrementalList); i++ {
			v.incrementalList[i] = otherListState.incrementalList[i]
		}

	} else {
		v.incrementalList = nil
	}

	// Copy flags
	v.hasValue = otherListState.hasValue
	v.updated = otherListState.updated
	v.deleted = otherListState.deleted
}
