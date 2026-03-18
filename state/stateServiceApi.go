package state

import (
	"encoding/binary"
	"log"

	"github.com/CS-551/HoloStream/internal/constants"
)

/******************************************************************************
			Exposed State Service APIs for local task state access
******************************************************************************/

// Now the task employs per-batch caching, so state is fetched and flushed in
// batch. Current APIs are oriented towards batch operations.
// WARNING: All APIs are NOT thread-safe. Local caller should ensure no
// concurrent access to the same StateService instance API (this is not related
// to StateCommAPIs - which allows concurrency).

/*
Request state from StateService.
Input parameters:
  - operatorID: which operator state this request is for
  - keys: each operator can hold multiple states, keys is a map of state IDs
    to the serialized keys to fetch. Note that the serialized keys for multiple
    states have the same fields except the state id:
    | op_id | bucket_id | state_id (different) | key |
  - bucketIDs: the bucket IDs corresponding to the keys - this is to avoid
    recomputation of bucket IDs for serialized keys (they are already computed
    in StateClient)

Return values:
  - a map of state IDs to the fetched serialized values
*/
func (s *StateService) GetManyMultiState(
	operatorID uint16,
	keys map[uint16][][]byte,
	bucketIDs []int64,
) map[uint16][][]byte {
	// TODO: operatorID is not used for now since we assume local StateService
	// only holds state for the local deployed operator. Future PR will make
	// this generalized - StateLookupTable is organized per operator.

	// Now all requested keys are migrated to local - get values from local
	// state backend
	res := make(map[uint16][][]byte)
	s.readLocalState(keys, res)
	return res
}

// Read one key from the local state backend.
func (s *StateService) GetOne(key []byte) []byte {
	if key == nil {
		log.Fatalln("No key to get")
	}
	return s.StateBackendImpl.Get(key)
}

// Write one key to the local state backend - overwrite existing value.
func (s *StateService) SetOne(key []byte, value []byte) {
	if key == nil {
		log.Fatalln("No key to set")
	}
	s.StateBackendImpl.Set(key, value)
}

// Merge one key into the local state backend.
func (s *StateService) MergeOne(key []byte, value []byte) {
	if key == nil {
		log.Fatalln("No key to merge")
	}
	s.StateBackendImpl.MergeMany([][]byte{key}, [][]byte{value})
}

// Delete one key from the local state backend.
func (s *StateService) DeleteOne(key []byte) {
	if key == nil {
		log.Fatalln("No key to delete")
	}
	s.StateBackendImpl.DeleteMany([][]byte{key})
}

// Write to local state backend - overwrite existing values
func (s *StateService) SetManyMultiState(
	keys map[uint16][][]byte,
	values map[uint16][][]byte,
	bucketIDs map[uint16][]int64,
) {
	if len(keys) == 0 {
		log.Fatalln("No keys to set")
	}

	// Write to local state backend for each state
	s.overwriteLocalState(keys, values)
}

// Merge values to local state backend - for ListState with append-only
func (s *StateService) MergeManyMultiState(
	keys map[uint16][][]byte,
	values map[uint16][][]byte,
	bucketIDs map[uint16][]int64,
) {
	if len(keys) == 0 {
		log.Fatalln("No keys to merge")
	}

	// Merge to local state backend for each state
	s.mergeLocalState(keys, values)
}

// Delete keys from the local state backend
func (s *StateService) DeleteMany(
	keys map[uint16][][]byte,
	bucketIDs map[uint16][]int64,
) {
	if len(keys) == 0 {
		log.Fatalln("No keys to delete")
	}

	// Delete from local state backend for each state
	s.deleteLocalState(keys)
}

// [stop-and-restart] Set values for multiple keys to local state backend.
// SetMany() always write to local state backend. This API is currently only
// used for state migration under stop-and-restart protocol
func (s *StateService) SetMany(keys [][]byte, values [][]byte) {
	if len(keys) == 0 {
		return
	}

	s.StateBackendImpl.SetMany(keys, values)
}

/******************************************************************************
			    State Service APIs used by State Comm Server
******************************************************************************/

// Read all keys and values for a range of buckets using RangeQuery
func (s *StateService) ReadLocalBucketRange(
	lowerBucketIdx int64,
	upperBucketIdx int64,
) ([][]byte, [][]byte) {
	// The boundaries of the bucket should include operator ID and bucket Idx
	bufSize := constants.OperatorIDSize + constants.BucketIdxSize

	lower := make([]byte, bufSize)
	binary.BigEndian.PutUint16(lower, s.OperatorID)
	binary.BigEndian.PutUint32(
		lower[constants.OperatorIDSize:],
		uint32(lowerBucketIdx),
	)

	higher := make([]byte, bufSize)
	binary.BigEndian.PutUint16(higher, s.OperatorID)
	binary.BigEndian.PutUint32(
		higher[constants.OperatorIDSize:],
		uint32(upperBucketIdx+1),
	)

	keys, values := s.StateBackendImpl.RangeQuery(lower, higher)
	return keys, values
}
