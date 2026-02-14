package coordinator

import (
	"context"
	"log"
	"net"

	pb "github.com/CS-551/HoloStream/internal/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// APIServer is for communication between the Coordinator and Clients
// All APIs are unary RPCs

type APIServer struct {
	pb.UnimplementedAPIServiceServer

	Coordinator *Coordinator
}

func (c *Coordinator) StartAPIService() {

	// Start listening on the API port
	lisAddr := c.Config.CoordinatorAPIAddr
	apiServer := &APIServer{Coordinator: c}

	// Setup the gRPC server
	lis, err := net.Listen("tcp", lisAddr)
	if err != nil {
		log.Fatalf("Error start API server: %v", err)
	}
	var opts []grpc.ServerOption
	grpcServer := grpc.NewServer(opts...)
	pb.RegisterAPIServiceServer(grpcServer, apiServer)
	log.Printf(
		"API service starts listening on %s ...\n",
		lisAddr,
	)
	grpcServer.Serve(lis)
}

/******************************************************************************
				   			gRPC API Implementations
******************************************************************************/

// Deploy and start the job. Returns only after the job is started.
func (s *APIServer) RunJob(
	ctx context.Context,
	jobConfig *pb.JobConfig,
) (*pb.Response, error) {

	// Get total number of tasks to be deployed
	numTasks := s.Coordinator.Dataflow.GetTotalNumTasks()
	numWorkers := s.Coordinator.WorkerManager.GetNumWorkers()

	// Check if there are enough workers to deploy the job
	if numTasks > numWorkers {
		return nil, status.Errorf(
			codes.Internal,
			"Number of tasks exceeds the number of workers, numTasks=%d, numWorkers=%d",
			numTasks,
			numWorkers,
		)
	}

	// Generate a task placement plan
	s.Coordinator.GetTaskPlacementPlan()

	// Generate key partitions for stateful operators
	s.Coordinator.InitKeyPartitions()

	// Deploy the tasks to workers
	s.Coordinator.StartJob()

	return &pb.Response{
		Info: "Job started",
	}, nil
}

// Re-scale the job. Returns only after the job is re-scaled.
func (s *APIServer) Rescale(
	ctx context.Context,
	rescaleConfig *pb.RescaleConfig,
) (*pb.Response, error) {

	// Check if there is deployed job by checking the task placement plan
	if s.Coordinator.TaskPlacementPlan == nil {
		return nil, status.Errorf(
			codes.Internal,
			"No deployed job to rescale",
		)
	}

	switch s.Coordinator.Config.ReconfigProtocol {
	case "stop-and-restart":
		s.rescaleStopAndRestart(rescaleConfig)
	default:
		return nil, status.Errorf(
			codes.Internal,
			"Unsupported reconfiguration protocol: %s",
			s.Coordinator.Config.ReconfigProtocol,
		)
	}

	return &pb.Response{
		Info: "Job re-scaled",
	}, nil
}

/******************************************************************************
				   		  Protocol specific utils
******************************************************************************/

func (s *APIServer) rescaleStopAndRestart(rescaleConfig *pb.RescaleConfig) {

	// Get updated worker list and prepare the reconfiguration
	updatedWorkers, newWorkers, removedWorkers, targetOperator := s.prepareReconfiguration(
		rescaleConfig,
	)

	// Drain in-flight data for stop and restart protocol
	upstreamTasks := s.drainInflightData(targetOperator)

	// Apply key space re-partition and state migration for stateful operators
	if targetOperator.IsStatefulOperator() {
		s.reconfigureStatefulOp(targetOperator, updatedWorkers)
	}

	// Deploy new tasks for scale-up and remove old tasks for scale-down
	s.rescaleTasksStopAndRestart(
		targetOperator,
		updatedWorkers,
		newWorkers,
		removedWorkers,
		int32(len(upstreamTasks)),
	)

	// Notify all upstream tasks to update downstream routing
	s.notifyUpstreamTasks(
		targetOperator,
		newWorkers,
		removedWorkers,
		upstreamTasks,
	)

	// Resume the upstreams
	s.resumeUpstreams(upstreamTasks)
}
