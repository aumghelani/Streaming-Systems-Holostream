package dataflow

import (
	"log"

	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/utils"
)

// Base struct for all stateful operators with 2 upstream operators
// IN1: input tuple type from upstream operator 1
// IN2: input tuple type from upstream operator 2
// K: key type

type StatefulOperatorBase2Upstream[IN1, IN2 tuple.Tuple, K comparable] struct {
	*StatefulOperatorBase[K]

	/****************************** Upstream 1 *******************************/
	// Name of the upstream operator 1
	UpstreamName1 string

	// Key assigner to extract the key from the input keyed stream.
	KeyAssigner1 *ka.KeyAssigner[IN1, K]

	/****************************** Upstream 2 *******************************/
	// Name of the upstream operator 2
	UpstreamName2 string

	// Key assigner to extract the key from the input keyed stream.
	KeyAssigner2 *ka.KeyAssigner[IN2, K]
}

/******************************************************************************
					  Init at Job Graph construction time
******************************************************************************/

// Enforce the type match for upstream 1 and upstream 2: their output type must
// match the respective key assigner input type
func NewStatefulOperatorBase2Upstream[IN1, IN2 tuple.Tuple, K comparable](
	operatorName string,
	upstream1 OperatorWith1OutputStream[IN1],
	keyAssigner1 *ka.KeyAssigner[IN1, K],
	upstream2 OperatorWith1OutputStream[IN2],
	keyAssigner2 *ka.KeyAssigner[IN2, K],
	stateClientType stateClient.StateClientType,
) *StatefulOperatorBase2Upstream[IN1, IN2, K] {

	return &StatefulOperatorBase2Upstream[IN1, IN2, K]{
		StatefulOperatorBase: NewStatefulOperatorBase[K](
			operatorName,
			stateClientType,
		),
		UpstreamName1: upstream1.GetName(),
		KeyAssigner1:  keyAssigner1,
		UpstreamName2: upstream2.GetName(),
		KeyAssigner2:  keyAssigner2,
	}
}

/******************************************************************************
						  Setup at task placement time
******************************************************************************/

// Override StatefulOperatorBase Setup() method
func (op *StatefulOperatorBase2Upstream[IN1, IN2, K]) Setup(
	para *utils.OperatorSetupParas,
) {

	if op.KeyAssigner1 == nil || op.KeyAssigner2 == nil {
		log.Fatalf(
			"Input stream KeyAssigner(s) unset for stateful operator %s",
			op.Name,
		)
	}
	subSupplierNames := op.Supplier.GetSubSupplierNames()
	if len(subSupplierNames) != 2 {
		log.Fatalln("Expected exactly two SubSuppliers for stateful operator")
	}
	op.StatefulOperatorBase.Setup(para)
}

/******************************************************************************
		    	  Implement Operator APIs for stateful operators
******************************************************************************/

// Set upstream operator's collector to keyby collector
func (op *StatefulOperatorBase2Upstream[IN1, IN2, K]) SetKeyedOutputStreamForUpstream(
	upstreams []Operator,
) {

	if len(upstreams) != 2 {
		log.Fatalln(
			"SetKeyedOutputStreamForUpstream(): Expected exactly two upstream operators",
		)
	}
	upstream1 := upstreams[0]
	upstream2 := upstreams[1]

	/*
		Enforced by type inference of the following API definition, we must
		have upstream1 matches 1st group of struct fields (UpstreamName1,
		KeyAssigner1, PeerCollector1), and upstream2 matches 2nd group of struct
		fields (UpstreamName2, KeyAssigner2, PeerCollector2).

		func Add2To1Stream[MATCH_TYPE1, MATCH_TYPE2 tuple.Tuple](
			df *Dataflow,
			upstream1 OperatorWith1OutputStream[MATCH_TYPE1],
			upstream2 OperatorWith1OutputStream[MATCH_TYPE2],
			downstream OperatorWith2InputStream[MATCH_TYPE1, MATCH_TYPE2],
		)

		Therefore, by default, upstream1 should match KeyAssigner1, and
		upstream2 should match KeyAssigner2. However, if upstream1 and upstream2
		have the same output type, type validation is bypassed in Add2To1Stream
		API. upstream1 and upstream2 become interchangeable when user calls
		Add2To1Stream - this is problemetic if we always assume upstream1
		matches KeyAssigner1 and upstream2 matches KeyAssigner2. To guarantee
		correctness, we have to check the names of upstream1 and upstream2 for
		correct matching.
	*/

	if upstream1.GetName() == op.UpstreamName1 {
		setKeybyCollectorForUpstream(op.KeyAssigner1, upstream1)
	} else if upstream1.GetName() == op.UpstreamName2 {
		setKeybyCollectorForUpstream(op.KeyAssigner2, upstream1)
	} else {
		log.Fatalf(
			"Upstream operator %s is not expected by operator %s",
			upstream1.GetName(),
			op.Name,
		)
	}

	if upstream2.GetName() == op.UpstreamName2 {
		setKeybyCollectorForUpstream(op.KeyAssigner2, upstream2)
	} else if upstream2.GetName() == op.UpstreamName1 {
		setKeybyCollectorForUpstream(op.KeyAssigner1, upstream2)
	} else {
		log.Fatalf(
			"Upstream operator %s is not expected by operator %s",
			upstream2.GetName(),
			op.Name,
		)
	}
}
