package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	//"github.com/CS-551/HoloStream/query/examples"
	"github.com/CS-551/HoloStream/query/test"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {

	log.Println("[Job INFO] run default dataflow")
	//return examples.Example_Count_Query()
	return test.CreateTestDataflow("high",  50000, 1500000, "readwrite", "full", 10000)
}
