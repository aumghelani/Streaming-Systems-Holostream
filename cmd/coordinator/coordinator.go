package main

import (
	"log"
	"os"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/coordinator"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/user"
)

func main() {

	if len(os.Args) != 1 && len(os.Args) != 2 {
		log.Fatalln(
			"Usage: ./coordinator <query-config-file>",
		)
	}

	// Read config from config file
	configPath := os.Args[1]
	config := configuration.ReadConfig(configPath)

	// Get the user-defined dataflow
	var df *dataflow.Dataflow
	df = user.DefaultDataflow()

	c := coordinator.NewCoordinator(config, df)
	c.Run()
}
