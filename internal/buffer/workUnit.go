package buffer

// WorkUnit is an element in the buffer. It has multiple types:
// 1. *Batch[T]
// 2. *DrainBarrier
// 3. *Watermark
// 4. *CheckpointBarrier - TODO
// 5. *InflightBarrier
// 6. *TerminationSignal

type WorkUnitType uint16

const (
	BatchWorkUnit WorkUnitType = iota + 1
	DrainBarrierWorkUnit
	WatermarkWorkUnit
	CheckpointBarrierWorkUnit
	InflightBarrierWorkUnit
	TerminationSignalWorkUnit
)

type WorkUnit interface {

	// Get the type of the WorkUnit
	GetType() WorkUnitType
}
