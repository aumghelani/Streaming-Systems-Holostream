package state

import (
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/state/stateBackend"
)

// State Service: Disaggregated State Management

type StateService struct {
	Config *configuration.Configuration

	// Local state backend implementation (e.g. memory, pebble, TiKV)
	StateBackendImpl stateBackend.StateBackend

	// OperatorID that this StateService instance is in charge of. Now a
	// StateService instance only serves one operator.
	OperatorID uint16

	// Local worker ID
	WorkerID uint16
}

// StateService is initiated at NewWorker(): StateBackend and StateCommService
// are started immediately; WorkerID is set after registration with the
// coordinator;
func NewStateService(
	config *configuration.Configuration,
) *StateService {
	return &StateService{
		Config:           config,
		StateBackendImpl: stateBackend.NewStateBackend(config),
	}
}
