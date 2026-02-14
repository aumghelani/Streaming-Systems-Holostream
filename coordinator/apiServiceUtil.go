package coordinator

import (
	"log"
	"sync"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/keyby/partition"
)

/******************************************************************************
					  	  Common utils for Rescale()
******************************************************************************/

// Process the rescaleConfig message and get the updated worker list for
// rescale - support both scale-up and scale-down. Returns:
// - updated full worker list
// - new worker list (can be empty)
// - removed worker list (can be empty)
// - target operator
func (s *APIServer) prepareReconfiguration(
	rescaleConfig *pb.RescaleConfig,
) ([]*ManagedWorker, []*ManagedWorker, []*ManagedWorker, dataflow.Operator) {

	// Validate the rescale config
	targetOperatorName := rescaleConfig.TargetRescaleOp
	targetOperator, ok := s.Coordinator.Dataflow.Operators[targetOperatorName]
	if !ok {
		log.Fatalf("Target operator %s does not exist\n", targetOperatorName)
	}
	curWorkerList, ok := s.Coordinator.TaskPlacementPlan[targetOperatorName]
	if !ok {
		log.Fatalf(
			"Target operator %s placement plan does not exist\n",
			targetOperatorName,
		)
	}

	// Get the target parallelism and current parallelism
	targetPara := rescaleConfig.TargetParallelism
	if targetPara <= 0 {
		log.Fatalf(
			"Invalid target parallelism: targetPara=%d\n",
			targetPara,
		)
	}
	curPara := int64(len(curWorkerList))

	// Identify scale-up or scale-down
	if targetPara == curPara {

		// TODO: enable this when we support key space rebalancing and task
		// placement change without changing parallelism
		log.Fatalf(
			"Invalid rescale config: targetPara=%d equals curPara=%d\n",
			targetPara,
			curPara,
		)
	}

	updatedWorkers := make([]*ManagedWorker, 0, int(targetPara))
	var newWorkers []*ManagedWorker
	var removedWorkers []*ManagedWorker
	if targetPara > curPara {

		// Scale-up case: acquire (targetPara - curPara) more workers
		newWorkers = s.Coordinator.WorkerManager.AllocateRandomWorkers(
			int(targetPara - curPara),
		)

		// Build the updated worker list with new workers
		for _, worker := range curWorkerList {
			updatedWorkers = append(updatedWorkers, worker)
		}
		for _, worker := range newWorkers {
			updatedWorkers = append(updatedWorkers, worker)
		}
	} else {

		// Scale-down case: remove (curPara - targetPara) workers
		// Deterministically remove the last few workers in the current list
		for i, worker := range curWorkerList {
			if int64(i) < targetPara {
				updatedWorkers = append(updatedWorkers, worker)
			} else {
				removedWorkers = append(removedWorkers, worker)
			}
		}
	}

	// Log the reconfiguration worker changes
	curWorkerLogging := make([]uint16, 0, len(curWorkerList))
	for _, worker := range curWorkerList {
		curWorkerLogging = append(curWorkerLogging, worker.WorkerId)
	}
	updatedWorkerLogging := make([]uint16, 0, len(updatedWorkers))
	for _, worker := range updatedWorkers {
		updatedWorkerLogging = append(updatedWorkerLogging, worker.WorkerId)
	}
	workersToAddLogging := make([]uint16, 0, len(newWorkers))
	for _, worker := range newWorkers {
		workersToAddLogging = append(workersToAddLogging, worker.WorkerId)
	}
	worksToRemoveLogging := make([]uint16, 0, len(removedWorkers))
	for _, worker := range removedWorkers {
		worksToRemoveLogging = append(worksToRemoveLogging, worker.WorkerId)
	}
	log.Printf(
		"[Reconfig worker INFO] Worker num change: %d -> %d\n",
		len(curWorkerList),
		len(updatedWorkers),
	)
	log.Printf(
		"[Reconfig worker INFO] Worker list change details: %v -> %v\n",
		curWorkerLogging,
		updatedWorkerLogging,
	)
	log.Printf("[Reconfig worker INFO] New workers: %v\n", workersToAddLogging)
	log.Printf(
		"[Reconfig worker INFO] Removed workers: %v\n",
		worksToRemoveLogging,
	)

	return updatedWorkers, newWorkers, removedWorkers, targetOperator
}

// Update key space partition for stateful operator during re-config
func (s *APIServer) updateKeyPartition(
	targetOperator dataflow.Operator,
	updatedWorkers []*ManagedWorker,
) map[uint16]map[uint16][]int {

	// Build the updated worker list with new workers
	updatedWorkerIds := make([]uint16, 0, len(updatedWorkers))
	for _, worker := range updatedWorkers {
		updatedWorkerIds = append(updatedWorkerIds, worker.WorkerId)
	}

	// Update the key partition with the updated worker list
	var policy partition.PartitionPolicy
	switch s.Coordinator.Config.PartitionPolicy {
	case "consistent-hashing":
		policy = partition.NewHashPartitionPolicy(s.Coordinator.Config)
	case "uniform":
		policy = partition.NewUniformPartitionPolicy(s.Coordinator.Config)
	default:
		log.Fatalf(
			"Unsupported partition policy: %s\n",
			s.Coordinator.Config.PartitionPolicy,
		)
	}
	curKeyPartition, ok := s.Coordinator.KeyPartitions[targetOperator.GetName()]
	if !ok {
		log.Fatalf(
			"Key partition for operator %s does not exist\n",
			targetOperator.GetName(),
		)
	}

	// Reconfigure() internally updates the current key partition
	// bucketOwnerChanges: map[source worker]map[dest worker][]bucketIdx
	bucketOwnerChanges := curKeyPartition.Reconfigure(updatedWorkerIds, policy)
	if len(bucketOwnerChanges) == 0 {
		log.Fatalf("Repartition has no effect\n")
	}

	// [Logging] log the bucket owner changes for debugging
	log.Println()
	log.Println(
		"Bucket owner transfer INFO (Bucket list in format of [startIdx, endIdx]):",
	)
	for srcWorker, destMap := range bucketOwnerChanges {
		for destWorker, bucketIndices := range destMap {

			var ranges [][2]int
			start := bucketIndices[0]
			prev := bucketIndices[0]
			for i := 1; i < len(bucketIndices); i++ {
				if bucketIndices[i] == prev+1 {
					prev = bucketIndices[i]
				} else {
					ranges = append(ranges, [2]int{start, prev})
					start = bucketIndices[i]
					prev = bucketIndices[i]
				}
			}
			// Add the last range
			ranges = append(ranges, [2]int{start, prev})

			// Log a worker owner transfer entry
			log.Printf(
				"  Worker %d -> Worker %d: %v\n",
				srcWorker,
				destWorker,
				ranges,
			)
		}
	}
	log.Println()
	return bucketOwnerChanges
}

// Convert source-based map to dest-based map
// bucketOwnerChanges: map[source worker]map[dest worker][]bucketIdx
// migrationPlan: map[dest worker][]*pb.MigrationInfo
// Make it public to be accessed by tests
func (s *APIServer) GenerateMigrationPlan(
	bucketOwnerChanges map[uint16]map[uint16][]int,
) map[uint16][]*pb.MigrationInfo {

	migrationPlan := make(map[uint16][]*pb.MigrationInfo)
	for sourceWorker, destWorkerMap := range bucketOwnerChanges {
		for destWorker, bucketIndices := range destWorkerMap {

			// Check if destWorker is already in the migration plan
			migrationInfoList, ok := migrationPlan[destWorker]
			if !ok {
				migrationInfoList = make([]*pb.MigrationInfo, 0)
			}

			// bucketIndices is a sorted list of bucket indices. Now we want to
			// convert it to a list of bucket ranges. For example, if
			// bucketIndices = [0, 1, 2, 4, 5], we want to convert it to
			// [0, 2], [4, 5]. We do this by iterating through the list and
			// checking if the next index is equal to the current index + 1.
			// If it is, we continue. If not, we add the current range to the
			// list of ranges and start a new range.
			var bucketRanges []*pb.BucketRange
			start, end := bucketIndices[0], bucketIndices[0]
			for i := 1; i < len(bucketIndices); i++ {
				if bucketIndices[i] == end+1 {
					end = bucketIndices[i]
				} else {
					bucketRanges = append(
						bucketRanges,
						&pb.BucketRange{
							LowerBucketIdx: int64(start),
							UpperBucketIdx: int64(end),
						},
					)
					start, end = bucketIndices[i], bucketIndices[i]
				}
			}
			// Add the last bucket range
			bucketRanges = append(
				bucketRanges,
				&pb.BucketRange{
					LowerBucketIdx: int64(start),
					UpperBucketIdx: int64(end),
				},
			)

			// Append the migration info for a src worker to the list
			migrationInfoList = append(
				migrationInfoList,
				&pb.MigrationInfo{
					TargetWorkerAddr: s.Coordinator.WorkerManager.GetWorkerStateCommAddr(
						sourceWorker,
					),
					BucketRanges: bucketRanges,
				},
			)

			// Reflect the migration info list update to the migration map
			migrationPlan[destWorker] = migrationInfoList
		}
	}

	return migrationPlan
}

// Get downstream info
func (s *APIServer) getDownstreamInfoList(
	targetOperatorId string,
) ([]*pb.DownstreamInfo, *pb.SerializedKeyLookupTable) {

	// Get downstream information
	var downstreamInfoList []*pb.DownstreamInfo
	downstreamOperatorIds := s.Coordinator.Dataflow.Streams[targetOperatorId].DownstreamOperators
	if len(downstreamOperatorIds) != 1 {
		log.Fatalln(
			"We do not support operators with multiple downstream operators",
		)
	}
	downstreamTasks := s.Coordinator.TaskPlacementPlan[downstreamOperatorIds[0]]
	for _, task := range downstreamTasks {
		downstreamInfoList = append(downstreamInfoList, &pb.DownstreamInfo{
			WorkerId:      uint32(task.WorkerId),
			DataPlaneAddr: task.DataPlaneAddr,
		})
	}

	// Check if the downstream operator is stateful
	var keybyCollectorRoutingTable *pb.SerializedKeyLookupTable
	if s.Coordinator.Dataflow.Operators[downstreamOperatorIds[0]].IsStatefulOperator() {
		keybyCollectorRoutingTable = &pb.SerializedKeyLookupTable{
			BucketRanges: s.Coordinator.KeyPartitions[downstreamOperatorIds[0]].Serialize(),
		}
	}

	return downstreamInfoList, keybyCollectorRoutingTable
}

// Get list of upstream tasks for target operator. This includes tasks from all
// upstream operators. Return: (i) list of upstream tasks, (ii) number of
// logical upstream operators
func (s *APIServer) getUpstreamList(
	targetOperatorName string,
) ([]*ManagedWorker, int) {

	// Get the upstream operator(s)
	upstreamOperatorNames := s.Coordinator.Dataflow.Streams[targetOperatorName].UpstreamOperators
	if len(upstreamOperatorNames) == 0 {
		log.Fatalln(
			"Invalid empty upstream operators",
		)
	}

	// Collect tasks from all upstream operators
	upstreamTasks := make([]*ManagedWorker, 0)
	for _, upstreamOperatorName := range upstreamOperatorNames {

		tasksPerUpstream, ok := s.Coordinator.TaskPlacementPlan[upstreamOperatorName]
		if !ok {
			log.Fatalf(
				"Upstream operator %s placement plan does not exist\n",
				upstreamOperatorName,
			)
		}
		upstreamTasks = append(upstreamTasks, tasksPerUpstream...)
	}
	return upstreamTasks, len(upstreamOperatorNames)
}

// Notify all upstream tasks of the target operator to update the routing:
// 1. Add/remove downstream connections as needed
// 2. Update the keyby collector routing table if needed
func (s *APIServer) notifyUpstreamTasks(
	targetOperator dataflow.Operator,
	newWorkers []*ManagedWorker,
	removedWorkers []*ManagedWorker,
	upstreamTasks []*ManagedWorker,
) {
	downstreamsToAddList := make([]*pb.DownstreamInfo, 0, len(newWorkers))
	for _, worker := range newWorkers {
		downstreamsToAddList = append(
			downstreamsToAddList,
			&pb.DownstreamInfo{
				WorkerId:      uint32(worker.WorkerId),
				DataPlaneAddr: worker.DataPlaneAddr,
			},
		)
	}

	downstreamsToRemoveList := make(
		[]*pb.DownstreamInfo,
		0,
		len(removedWorkers),
	)
	for _, worker := range removedWorkers {
		downstreamsToRemoveList = append(
			downstreamsToRemoveList,
			&pb.DownstreamInfo{
				WorkerId:      uint32(worker.WorkerId),
				DataPlaneAddr: worker.DataPlaneAddr,
			},
		)
	}

	// If the target operator is stateful, update the routing table (key
	// partition) for its upstream tasks KeyByCollector
	var keybyCollectorRoutingTable *pb.SerializedKeyLookupTable
	if targetOperator.IsStatefulOperator() {
		updatedKeyPartition := s.Coordinator.KeyPartitions[targetOperator.GetName()]
		keybyCollectorRoutingTable = &pb.SerializedKeyLookupTable{
			BucketRanges: updatedKeyPartition.Serialize(),
		}
	}

	// Notify all upstream tasks to update their downstream routing
	var wg sync.WaitGroup
	for _, task := range upstreamTasks {
		wg.Add(1)
		go task.UpdateDownstreamRouting(&pb.UpdateDownstreamRouting{
			DownstreamsToAdd:           downstreamsToAddList,
			DownstreamsToRemove:        downstreamsToRemoveList,
			KeybyCollectorRoutingTable: keybyCollectorRoutingTable,
		}, &wg)
	}
	wg.Wait()
}

/******************************************************************************
					  Utils for stop-and-restart Rescale()
******************************************************************************/

// Drain in-flight data for stop and restart api
func (s *APIServer) drainInflightData(
	targetOperator dataflow.Operator,
) []*ManagedWorker {

	targetOperatorName := targetOperator.GetName()

	// Get the upstream tasks
	upstreamTasks, _ := s.getUpstreamList(targetOperatorName)

	// First pause the upstream tasks
	start := time.Now()
	log.Printf("[Rescale info] Start draining in-flight data\n")

	var wg sync.WaitGroup
	for _, task := range upstreamTasks {
		wg.Go(task.Pause)
	}
	wg.Wait()

	// Wait for the data drained notification from all target operator tasks
	targetTasks := s.Coordinator.TaskPlacementPlan[targetOperatorName]
	for _, task := range targetTasks {
		wg.Go(task.WaitDataDrain)
	}
	wg.Wait()

	end := time.Now()
	log.Printf(
		"[Stop-and-restart INFO] All data drained! Data draining time: %v\n\n",
		end.Sub(start),
	)

	return upstreamTasks
}

// Re-compute the key partition and migrate state for stateful operator.
// targetOperator: the stateful operator to be reconfigured
// updatedWorkers: the updated worker list after reconfiguration
func (s *APIServer) reconfigureStatefulOp(
	targetOperator dataflow.Operator,
	updatedWorkers []*ManagedWorker,
) {

	log.Printf("[Rescale info] Recompute new key partition and migrate state\n")
	start := time.Now()

	// Re-partition the key space based on updated worker list
	bucketOwnerChanges := s.updateKeyPartition(targetOperator, updatedWorkers)

	// bucketOwnerChanges: map[source worker]map[dest worker][]bucketIdx
	// We need to re-organize bucket ownership transfer info as follows:
	// Map[dest worker][]*pb.MigrationInfo
	// Each MigrationInfo contains the source worker and the []*BucketRange
	migrationPlan := s.GenerateMigrationPlan(bucketOwnerChanges)

	// Migrate the state for stop and restart protocol
	s.migrateState(migrationPlan)

	end := time.Now()
	log.Printf("\n[Rescale info] State migration done!\n")
	log.Printf("[Timer info] State migration time: %v\n", end.Sub(start))
}

// Execute state migration
// migrationPlan: map[dest worker][]*pb.MigrationInfo
func (s *APIServer) migrateState(
	migrationPlan map[uint16][]*pb.MigrationInfo,
) {

	var wg sync.WaitGroup
	for destWorkerId, migrationInfoList := range migrationPlan {

		// Send the StateMigration request to the dest worker which will pull
		// the state from source workers
		destWorker := s.Coordinator.WorkerManager.GetWorker(destWorkerId)
		wg.Add(1)
		go destWorker.StateMigration(migrationInfoList, &wg)
	}
	wg.Wait()
}

// Deploy new tasks for scale-up and remove old tasks for scale-down
func (s *APIServer) rescaleTasksStopAndRestart(
	targetOperator dataflow.Operator,
	updatedWorkers []*ManagedWorker,
	newWorkers []*ManagedWorker,
	removedWorkers []*ManagedWorker,
	expectedNumUpstreams int32, // Needed by new tasks
) {

	// Get the downstream information of the target operator for new tasks
	targetOperatorName := targetOperator.GetName()
	downstreamInfoList, keybyCollectorRoutingTable := s.getDownstreamInfoList(
		targetOperatorName,
	)
	var wg sync.WaitGroup

	// Deploy the new tasks
	for _, worker := range newWorkers {
		wg.Add(1)
		go worker.DeployTask(&pb.TaskAssignment{
			TaskId:                     targetOperatorName,
			DownstreamInfoList:         downstreamInfoList,
			ExpectedNumUpstream:        expectedNumUpstreams,
			KeybyCollectorRoutingTable: keybyCollectorRoutingTable,
		}, &wg)
	}

	// Stop the removed tasks
	for _, worker := range removedWorkers {
		wg.Add(1)
		go worker.StopTask(&pb.Terminate{}, &wg)
	}
	wg.Wait()

	// Update the task placement plan after task deployment/removal
	s.Coordinator.TaskPlacementPlan[targetOperatorName] = updatedWorkers
	log.Printf(
		"\n[Rescale info] New tasks deployed and running; old tasks removed\n\n",
	)
}

// Resume the upstreams
func (s *APIServer) resumeUpstreams(upstreamTasks []*ManagedWorker) {

	var wg sync.WaitGroup
	for _, task := range upstreamTasks {
		wg.Go(task.Resume)
	}
	wg.Wait()

	log.Printf("\n[Rescale info] Task successfully resumed \n\n")
}
