package worker

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/syncflag"
	"github.com/CS-551/HoloStream/state"
	"google.golang.org/grpc"
)

type Worker struct {
	// Global config
	Config *configuration.Configuration

	// Unique worker ID - this is assigned by coordinator after registration
	WorkerId uint16

	// User-defined dataflow
	Dataflow *dataflow.Dataflow

	// Connection to the Coordinator (control plane channel)
	Stream grpc.BidiStreamingClient[pb.WorkerToCoordinator, pb.CoordinatorToWorker]

	// Task assignment - set after task assignment request from coordinator
	AssignedTask dataflow.Operator

	// Sync flag to check if the assigned task setup has finished
	TaskAssigned *syncflag.SyncFlag

	// Sync channel to indicate the task has been assigned
	TaskReady chan struct{}

	// [stop-and-restart] Fetched in-memory task metadata during state migration
	TaskInitMetadata [][]byte

	// State service
	StateService *state.StateService
}

func NewWorker(
	config *configuration.Configuration,
	df *dataflow.Dataflow,
) *Worker {
	return &Worker{
		Config: config,
		// Collect user-defined dataflow
		Dataflow:     df,
		TaskAssigned: syncflag.NewSyncFlag(),
		TaskReady:    make(chan struct{}),
		StateService: state.NewStateService(config),
	}
}

func (w *Worker) Run() {
	// Start the state comm service for external state access
	go w.startStateCommService(w.StateService)

	// Start data plane service
	go w.StartDataPlaneService()

	// Establish the control plane channel to the Coordinator
	go w.StartControlPlane()

	// Wait until task is ready - triggered by TaskAssignment message
	<-w.TaskReady

	// Run the task
	if w.AssignedTask.IsSource() {
		// This is a source task - Execute source method
		w.AssignedTask.RunSource()
	} else {
		// This is a non-source task - start the main loop and consume input

		for {

			// Update the processing latency in MetricCollector.
			w.AssignedTask.UpdateProcessingLatency()

			// Get the next WorkUnit from upstream
			workUnit, subSupplierName := w.AssignedTask.GetWorkUnit()

			switch workUnit.GetType() {

			case buffer.BatchWorkUnit:
				// WorkUnit is a batch of data records

				// Trigger prefetch for next batch (if enabled)
				if w.Config.PrefetchBatch {
					go w.AssignedTask.Prefetch()
				}

				// Update input-related metrics in MetricCollector
				w.AssignedTask.UpdateInputMetrics(workUnit)

				// Process records in the batch locally
				w.AssignedTask.ProcessBatch(workUnit, subSupplierName)

			case buffer.WatermarkWorkUnit:
				// workUnit is a progressed Watermark
				wm, ok := workUnit.(*buffer.Watermark)
				if !ok {
					log.Fatalln("Failed to cast WorkUnit to Watermark")
				}

				// Process the watermark locally
				w.AssignedTask.ProcessProgressedWatermark(wm)
				w.AssignedTask.BroadcastWatermark(wm)
			case buffer.DrainBarrierWorkUnit:
				// [stop-and-restart] workUnit is an algined DrainBarrier: we
				// get drainBarriers from all upstreams -> notify Coordiantor
				// draining success.
				w.NotifyDataDrained()

			case buffer.CheckpointBarrierWorkUnit:
				// workUnit is a CheckpointBarrier
				log.Fatalln("CheckpointBarrierWorkUnit is not implemented yet")

			default:
				log.Fatalln("Unknown WorkUnit type in Worker main loop", workUnit.GetType())
			}
		}
	}
}
