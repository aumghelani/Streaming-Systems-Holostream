package coordinator

import (
	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/keyby"
)

type Coordinator struct {

	// Global config
	Config *configuration.Configuration

	// User-defined dataflow: 1 Coordinator per dataflow
	Dataflow *dataflow.Dataflow

	// WorkerManager for managing workers
	WorkerManager *WorkerManager

	// Task placement plan
	// Key: Operator ID, Value: List of selected workers
	TaskPlacementPlan map[string][]*ManagedWorker

	// KeyPartitions: expected key space partition for each stateful operator
	// Key: Stateful operator ID, Value: Key space partition
	// Only stateful operators are presnet in this map
	KeyPartitions map[string]*keyby.KeyLookupTable
}

func NewCoordinator(
	config *configuration.Configuration,
	df *dataflow.Dataflow,
) *Coordinator {

	coordinator := &Coordinator{
		Config:        config,
		Dataflow:      df,
		WorkerManager: NewWorkerManager(),
		KeyPartitions: make(map[string]*keyby.KeyLookupTable),
	}

	return coordinator
}

func (c *Coordinator) Run() {

	// Start the control plane service for Worker registration
	go c.StartControlPlaneService()

	// Start the user API service
	go c.StartAPIService()

	// Start the metric collector service
	go c.StartMetricCollectorService()

	// Wait
	wait := make(chan struct{})
	<-wait
}
