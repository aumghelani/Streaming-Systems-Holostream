package dataflow

import (
	"log"

	"github.com/CS-551/HoloStream/api/collector"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/utils"
)

// This is the base struct for all stateful operators. On top of it, we have
// another layer of base struct for different number of upstreams.
// Example stateful operator embedding hierarchy:
// 1. StatefulMapper ->
// 2. StatefulOperatorBase1Upstream (stateful operator with 1 upstream) ->
// 3. StatefulOperatorBase ->
// 4. OperatorBase

type StatefulOperatorBase[K comparable] struct {
	*OperatorBase

	// Client to communicate with StateService
	StateClient *stateClient.StateClient[K]
}

/******************************************************************************
					  Init at Job Graph construction time
******************************************************************************/

func NewStatefulOperatorBase[K comparable](
	operatorName string,
	stateClientType stateClient.StateClientType,
) *StatefulOperatorBase[K] {

	opBase := NewOperatorBase(operatorName)
	opBase.SetStatefulOperator()

	return &StatefulOperatorBase[K]{
		OperatorBase: opBase,
		StateClient:  stateClient.NewStateClient[K](stateClientType),
	}
}

/******************************************************************************
						  Setup at task placement time
******************************************************************************/

// Override OperatorBase Setup() method. It calls the base Setup() method from
// OperatorBase
func (op *StatefulOperatorBase[K]) Setup(
	para *utils.OperatorSetupParas,
) {

	op.OperatorBase.Setup(para)
	op.StateClient.Setup(
		op.Id,
		para.StateService,
		para.Config,
	)
}

/******************************************************************************
		    	  Implement Operator APIs for stateful operators
Note: If the API implementation involves input type or PeerCollector, the API
will be implemented in corresponding StatefulOperatorBaseXUpstream struct
******************************************************************************/

// Fetch local in-memory task metadata for affected key space (buckets)
func (op *StatefulOperatorBase[K]) FetchMetadataForMigration(
	affectedBuckets map[uint64]struct{},
) []byte {
	return nil
}

/******************************************************************************
		   			   Utils for all StatefulOperatorBase
******************************************************************************/

// Set upstream operator's collector to keyby collector
func setKeybyCollectorForUpstream[IN tuple.Tuple, K comparable](
	downstreamKeyAssigner *ka.KeyAssigner[IN, K],
	upstream Operator,
) {

	// Use generic type of downstream stateful operator to init the keyby
	// collector of the upstream operator
	keyByCollector := collector.NewKeybyCollector(
		downstreamKeyAssigner,
		upstream.GetName(),
	)

	// If the upstream operator is source, we could have added watermark
	// generator to its collector. If we want to reset its collector to keyby
	// collector, we need to copy its possible watermark generator as well.
	if _, ok := upstream.(SourceOperator[IN]); ok {
		collector := upstream.GetCollector()
		// Timesamp assigner and watermark generator are set together
		// They are either all set or all not set. Check if timestamp assigner
		// is set is enough
		tsAssigner, ok := collector.GetTsAssigner()
		if ok {
			log.Println(
				"[TimeAssigner INFO] Source inits KeyByCollector with TimestampAssigner and WatermarkGenerator",
			)
			keyByCollector.SetTsAssignerAndWatermarkGenerator(
				tsAssigner,
				collector.GetWatermarkGenerator(),
			)
		}
	}
	upstream.SetCollector(keyByCollector)
}
