package state

import (
	"log"
)

/******************************************************************************
						Helpers for local state access
******************************************************************************/

// Read keys from local state backend
func (s *StateService) readLocalState(
	keys map[uint16][][]byte,
	values map[uint16][][]byte,
) {
	for stateID, keys := range keys {
		values[stateID] = s.StateBackendImpl.GetMany(keys)
	}
}

// Write keys and values to local state backend - overwrite
func (s *StateService) overwriteLocalState(
	keys map[uint16][][]byte,
	values map[uint16][][]byte,
) {
	for stateID, keys := range keys {
		if vals, ok := values[stateID]; ok {
			s.StateBackendImpl.SetMany(keys, vals)
		} else {
			log.Fatalf("Values for state ID %d not found\n", stateID)
		}
	}
}

// Write keys to local state backend - merge
func (s *StateService) mergeLocalState(
	keys map[uint16][][]byte,
	values map[uint16][][]byte,
) {

	for stateID, keys := range keys {
		if vals, ok := values[stateID]; ok {
			s.StateBackendImpl.MergeMany(keys, vals)
		} else {
			log.Fatalf("Values for state ID %d not found\n", stateID)
		}
	}
}

// Delete keys from local state backend
func (s *StateService) deleteLocalState(
	keys map[uint16][][]byte,
) {
	for _, keys := range keys {
		s.StateBackendImpl.DeleteMany(keys)
	}
}
