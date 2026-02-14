package dataflow

import (
	"log"

	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/utils"
)

// Base struct for all stateful operators with 1 upstream operator
// IN: input tuple type
// K: key type

type StatefulOperatorBase1Upstream[IN tuple.Tuple, K comparable] struct {
	*StatefulOperatorBase[K]

	// Key assigner to extract the key from the input keyed stream.
	KeyAssigner *ka.KeyAssigner[IN, K]
}

/******************************************************************************
					  Init at Job Graph construction time
******************************************************************************/

func NewStatefulOperatorBase1Upstream[IN tuple.Tuple, K comparable](
	operatorName string,
	keyAssigner *ka.KeyAssigner[IN, K],
	stateClientType stateClient.StateClientType,
) *StatefulOperatorBase1Upstream[IN, K] {

	return &StatefulOperatorBase1Upstream[IN, K]{
		StatefulOperatorBase: NewStatefulOperatorBase[K](
			operatorName,
			stateClientType,
		),
		KeyAssigner: keyAssigner,
	}
}

/******************************************************************************
						  Setup at task placement time
******************************************************************************/

// Override StatefulOperatorBase Setup() method
func (op *StatefulOperatorBase1Upstream[IN, K]) Setup(
	para *utils.OperatorSetupParas,
) {

	if op.KeyAssigner == nil {
		log.Fatalf(
			"Input stream KeyAssigner unset for stateful operator %s",
			op.Name,
		)
	}
	subSupplierNames := op.Supplier.GetSubSupplierNames()
	if len(subSupplierNames) != 1 {
		log.Fatalln("Expected exactly one SubSupplier for stateful operator")
	}
	op.StatefulOperatorBase.Setup(para)
}

/******************************************************************************
		    	  Implement Operator APIs for stateful operators
******************************************************************************/

// Set upstream operator's collector to keyby collector
func (op *StatefulOperatorBase1Upstream[IN, K]) SetKeyedOutputStreamForUpstream(
	upstreams []Operator,
) {

	// Only expect 1 upstream operator
	if len(upstreams) != 1 {
		log.Fatalln(
			"SetKeyedOutputStreamForUpstream(): Expected exactly one upstream operator",
		)
	}
	setKeybyCollectorForUpstream(op.KeyAssigner, upstreams[0])
}
