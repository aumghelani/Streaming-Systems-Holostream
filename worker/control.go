package worker

import (
	"context"
	"log"

	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/keyby"
	"github.com/CS-551/HoloStream/internal/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (w *Worker) StartControlPlane() {

	// Register to the Coordinator
	w.RegisterToCoordinator()

	// Worker ID is assigned after registration. We pass it to State Service
	w.StateService.WorkerID = w.WorkerId

	// Main loop for receving control messages from the Coordinator
	for {

		// Receive a control msg from Coordinator
		in, err := w.Stream.Recv()
		if err != nil {
			log.Fatalf(
				"[Worker %d Terminated] Worker shut down by terminated Coordinator\n",
				w.WorkerId,
			)
		}

		// Based on different control message type, trigger different handlers
		switch msg := in.Message.(type) {
		case *pb.CoordinatorToWorker_TaskAssignmentMsg:
			w.HandleTaskAssignment(msg)
		case *pb.CoordinatorToWorker_PauseMsg:
			w.HandlePause(msg)
		case *pb.CoordinatorToWorker_RestartMsg:
			w.HandleRestart(msg)
		case *pb.CoordinatorToWorker_StateMigrationMsg:
			w.HandleStateMigration(msg)
		case *pb.CoordinatorToWorker_UpdateDownstreamRoutingMsg:
			w.HandleUpdateDownstreamRouting(msg)
		case *pb.CoordinatorToWorker_TerminateMsg:
			w.HandleTerminate(msg)
		default:
			log.Fatalf("Unknown message type: %v\n", msg)
		}
	}
}

func (w *Worker) RegisterToCoordinator() {

	// Connect to the coordinator
	conn, err := grpc.NewClient(
		w.Config.CoordinatorAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("Failed to connect to the coordinator: %v", err)
	}
	client := pb.NewCooridnatorServiceClient(conn)
	stream, err := client.RegisterToCoordinator(context.Background())
	if err != nil {
		log.Fatalf("Failed to create stream to the coordinator: %v", err)
	}

	// Store the stream for future use
	w.Stream = stream

	// The first Worker-to-Coordinator message is Registration
	registrationMsg := &pb.WorkerToCoordinator{
		Message: &pb.WorkerToCoordinator_RegistrationMsg{
			RegistrationMsg: &pb.Registration{
				DataPlanePort: w.Config.DataPlanePort,
				StateCommPort: w.Config.StateCommPort,
			},
		},
	}
	if err := stream.Send(registrationMsg); err != nil {
		log.Fatalf("Failed to send registration message: %v", err)
	}

	// Wait for the registration ACK from the Coordinator
	expectedAckMsg := "Registration success"
	w.WaitRegistrationAck(expectedAckMsg)

	log.Println("Registration to Coordinator success!")
}

/******************************************************************************
				   Handlers for Coordinator control messages
******************************************************************************/

// Handler for TaskAssignment message
func (w *Worker) HandleTaskAssignment(
	msg *pb.CoordinatorToWorker_TaskAssignmentMsg,
) {
	taskAssignment := msg.TaskAssignmentMsg

	// Set the assigned task
	w.AssignedTask = w.Dataflow.Operators[taskAssignment.TaskId]

	// Construct the task setup parameters
	para := &utils.OperatorSetupParas{
		Config:             w.Config,
		OperatorName:       taskAssignment.TaskId,
		WorkerID:           w.WorkerId,
		StateService:       w.StateService,
		DownstreamInfoList: taskAssignment.DownstreamInfoList,
		ExpectNumUpstream:  int(taskAssignment.ExpectedNumUpstream),
	}

	// if the task is a source operator, set the source replica id
	if taskAssignment.SourceReplicaId != nil {
		para.SourceReplicaID = *taskAssignment.SourceReplicaId
	}

	// Set the routing table for keyby collector if it's passed in
	if taskAssignment.KeybyCollectorRoutingTable != nil {
		para.KeybyCollectorRoutingTable = keyby.DeserializeKeyLookupTable(
			taskAssignment.KeybyCollectorRoutingTable.BucketRanges,
			w.Config,
		)
	}

	log.Printf(
		"Worker %d:%s (WorkerId:DataPlanePort) received task [%s]\n",
		w.WorkerId,
		w.Config.DataPlanePort,
		taskAssignment.TaskId,
	)

	// Initialize the assigned task
	w.AssignedTask.Setup(para)

	// [stop-and-restart] During stop-and-restart state migration, we could have
	// fetched the in-memory task metadata (stored in worker memory) from the
	// remote worker. During task initialization, we should load the fetched
	// metadata if exists
	if len(w.TaskInitMetadata) > 0 {
		totalReceivedMetadataSize := 0
		for _, metadata := range w.TaskInitMetadata {
			w.AssignedTask.InsertMigratedMetadata(metadata)
			totalReceivedMetadataSize += len(metadata)
		}
	}

	// Now task is successfully initialized
	// Signal all waiting incoming connections from upstream tasks to proceed
	w.TaskAssigned.Signal()
	log.Println("Task initialized! Waiting for upstream connections...")

	// Notify worker main routine that worker is completely ready to run
	w.TaskReady <- struct{}{}

	// Set the assign operator ID to the state service
	w.StateService.OperatorID = w.AssignedTask.GetId()

	// Send the response back to the Coordinator
	ackMsg := "Task ready to run"
	w.AckCoordinator(ackMsg)
}

// Handler for Pause message
func (w *Worker) HandlePause(msg *pb.CoordinatorToWorker_PauseMsg) {

	// Pause the task
	w.AssignedTask.Pause()

	// Send the response back to the Coordinator
	ackMsg := "Task successfully paused"
	w.AckCoordinator(ackMsg)
}

// Handler for Restart message
func (w *Worker) HandleRestart(msg *pb.CoordinatorToWorker_RestartMsg) {

	// Resume the task
	w.AssignedTask.Resume()

	// Send the response back to the Coordinator
	ackMsg := "Task restarted"
	w.AckCoordinator(ackMsg)
}

// Handler for StateMigration message
// Coordinator notifies this worker to pull state from another worker
func (w *Worker) HandleStateMigration(
	msg *pb.CoordinatorToWorker_StateMigrationMsg,
) {
	migrationInfoList := msg.StateMigrationMsg.MigrationInfoList

	if len(migrationInfoList) == 0 {
		log.Fatalf("Invalid state migration info list\n")
	}

	// Linearly pull state from each worker
	// TODO: now the control plane handles the data migration directly. Should
	// move it to data service or task api
	for _, migrationInfo := range migrationInfoList {
		w.requestMigration(migrationInfo)
	}

	// Now state migration is done, notify the Coordinator
	ackMsg := "State migration done"
	w.AckCoordinator(ackMsg)
}

// Handler for updating downstream routing while the job is running
// 1. Add/Remove downstream connections
// 2. Update the collector routing table for keyby collector
func (w *Worker) HandleUpdateDownstreamRouting(
	msg *pb.CoordinatorToWorker_UpdateDownstreamRoutingMsg,
) {

	req := msg.UpdateDownstreamRoutingMsg
	w.AssignedTask.UpdateDownstreamRouting(
		req.DownstreamsToAdd,
		req.DownstreamsToRemove,
		req.KeybyCollectorRoutingTable,
	)

	// Send the response back to the Coordinator
	ackMsg := "Downstream routing updated"
	w.AckCoordinator(ackMsg)
}

// Handle task termination message
func (w *Worker) HandleTerminate(
	msg *pb.CoordinatorToWorker_TerminateMsg,
) {

	// Terminate the assigned task
	w.AssignedTask.Terminate()

	// Send the response back to the Coordinator
	ackMsg := "Task terminated"
	w.AckCoordinator(ackMsg)

	// TODO: gracefully shutdown the worker process if needed
}

/******************************************************************************
				   				Helper functions
******************************************************************************/

// Worker notifies the Coordinator that in-flight data has been drained
func (w *Worker) NotifyDataDrained() {

	// Notify the Coordinator in-flight data has been drained
	ackMsg := "Data drained"
	w.AckCoordinator(ackMsg)
}

// Send ACK to the Coordinator with ack msg
func (w *Worker) AckCoordinator(ackMsg string) {

	responseMsg := &pb.WorkerToCoordinator{
		Message: &pb.WorkerToCoordinator_ResponseMsg{
			ResponseMsg: &pb.Response{
				Info: ackMsg,
			},
		},
	}
	if err := w.Stream.Send(responseMsg); err != nil {
		log.Fatalf(
			"Failed to ACK Coordinator with ack msg %s: %v\n",
			ackMsg,
			err,
		)
	}
}

// Wait for the ACK message from Coordinator and check the ack msg
func (w *Worker) WaitACK(ackMsg string) {

	// Wait for the response from the Coordinator
	in, err := w.Stream.Recv()
	if err != nil {
		log.Fatalf(
			"Failed to receive Coordinator ack with expected ack msg %s: %v",
			ackMsg,
			err,
		)
	}

	// Check the ack msg
	responseMsg, ok := in.Message.(*pb.CoordinatorToWorker_ResponseMsg)
	if !ok || responseMsg.ResponseMsg.Info != ackMsg {
		log.Fatalf(
			"Coordinator ACK format incorrect with expected ack msg: %s\n",
			ackMsg,
		)
	}
}

// Wait for registration response from the Coordinator
func (w *Worker) WaitRegistrationAck(ackMsg string) {

	// Wait for the response from the Coordinator
	in, err := w.Stream.Recv()
	if err != nil {
		log.Fatalf("Failed to receive Coordinator ack: %v", err)
	}

	// Check the ack msg
	registrationResponse, ok := in.Message.(*pb.CoordinatorToWorker_RegistrationResponseMsg)
	if !ok || registrationResponse.RegistrationResponseMsg.Info != ackMsg {
		log.Fatalf("Coordinator registratoin ACK incorrect\n")
	}

	// Set the worker ID
	w.WorkerId = uint16(registrationResponse.RegistrationResponseMsg.WorkerId)

	// Print out the assigned worker ID
	log.Printf(
		"[info] Worker ID assigned by Coordinator: %d\n",
		registrationResponse.RegistrationResponseMsg.WorkerId,
	)
}
