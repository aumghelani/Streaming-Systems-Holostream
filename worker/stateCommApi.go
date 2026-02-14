package worker

import (
	"context"
	"log"

	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/state/stateBackend"
)

/******************************************************************************
		   Exposed State Service APIs for remote state access
******************************************************************************/

// [Stop-and-restart] API for state migration. Multiple workers can call this
// api concurrently to pull state. This is a directional connection which is
// only maintained during state migration
func (s *StateServiceCommServer) PullStatePartition(
	targetBuckets *pb.BucketsToBePulled,
	stream pb.StateCommService_PullStatePartitionServer,
) error {

	// Only allow state migration if local state backend is memory or pebble
	switch s.stateService.StateBackendImpl.(type) {
	case *stateBackend.MemoryStateBackend, *stateBackend.PebbleStateBackend:
	default:
		log.Fatalln("Unsupported state service type for PullStatePartition()")
	}

	// List of target buckets to be pulled: [[lowBucketIdx, upBucketIdx], ...]
	bucketRanges := targetBuckets.BucketRanges

	// State migration chunk size
	maxChunkSize := s.stateService.Config.StateMigrationChunkSize
	stateChunkSender := NewStateChunkSender(
		stream,
		maxChunkSize,
		newStateChunkMsg,
	)

	// Migrate state for all target buckets
	for _, bucketIdx := range bucketRanges {

		// Get all states for the requested bucket range
		resKeys, resValues := s.stateService.ReadLocalBucketRange(
			bucketIdx.LowerBucketIdx,
			bucketIdx.UpperBucketIdx,
		)

		// Send states in chunks
		stateChunkSender.Send(resKeys, resValues)
	}

	// Flush the remaining states in the buffer and notify end of stream
	stateChunkSender.Flush()

	// Close the stream
	return nil
}

// [Stop-and-restart] Migrate task in-memory metadata e.g. timer, active window
func (s *StateServiceCommServer) MigrateTaskMetadata(
	ctx context.Context,
	targetBuckets *pb.BucketsToBePulled,
) (*pb.TaskMetadata, error) {

	// Extract all affected buckets from the request
	affectedBuckets := make(map[uint64]struct{})
	for _, bucketRange := range targetBuckets.BucketRanges {
		for bucketIdx := bucketRange.LowerBucketIdx; bucketIdx <= bucketRange.UpperBucketIdx; bucketIdx++ {
			affectedBuckets[uint64(bucketIdx)] = struct{}{}
		}
	}

	return &pb.TaskMetadata{
		Metadata: s.worker.AssignedTask.FetchMetadataForMigration(
			affectedBuckets,
		),
	}, nil
}
