package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/query/examples"
	// "github.com/CS-551/HoloStream/query/examples"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

	log.Println("[Job INFO] run default dataflow")
	return examples.Example_Count_Query()
	// return test.CreateTestDataflow("high", 1000, 30000, "readwrite")
}
