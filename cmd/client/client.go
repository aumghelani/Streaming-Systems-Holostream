package main

import (
	"context"
	"log"
	"os"
	"strconv"

	"github.com/CS-551/HoloStream/internal/configuration"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {

	// Client sends 2 types of requests to the Coordinator API service:
	// 1. Deploy a job: Coordinator RunJob() unary RPC
	// 2. Rescale a job: Coordinator Rescale() unary RPC

	if len(os.Args) < 2 {
		log.Fatalln("Usage: ./client.go <action> <optional-args>")
		log.Fatalln("       action: deploy, rescale")
	}

	switch os.Args[1] {
	case "deploy":
		if len(os.Args) != 3 {
			log.Fatalln(
				"Usage: ./client.go deploy <config-path>",
			)
		}
		// Just deploy the job and return
		log.Println("[Client INFO] Deploy the job ...")
		configPath := os.Args[2]
		deployJob(configPath)
	case "rescale":

		// Get target operator and target parallelism from command line args
		if len(os.Args) != 5 {
			log.Fatalln(
				"Usage: ./client.go rescale <target-operator> <target-parallelism> <config-path>",
			)
		}
		targetOperator := os.Args[2]
		targetParallelism, err := strconv.ParseInt(os.Args[3], 10, 64)
		if err != nil {
			log.Fatalf("Invalid target parallelism: %v\n", err)
		}

		// Rescale the job
		log.Println("[Client INFO] Rescale the job ...")
		configPath := os.Args[4]
		rescaleJob(targetOperator, targetParallelism, configPath)
	default:
		log.Fatalf("Unknown action: %s\n", os.Args[1])
	}
}

// Deploy the job
func deployJob(configPath string) {

	// Connect to the coordinator API service
	client := connectCoordinator(configPath)

	jobConfig := &pb.JobConfig{}
	resp, err := client.RunJob(context.Background(), jobConfig)
	if err != nil {
		log.Fatalf("Failed to deploy the job: %v", err)
	}

	// Print the response
	log.Printf("Job deployment response: %v\n", resp.Info)
}

// Rescale the job
func rescaleJob(targetOperator string, targetParallelism int64, configPath string) {

	// Connect to the coordinator API service
	client := connectCoordinator(configPath)

	rescaleConfig := &pb.RescaleConfig{
		TargetRescaleOp:   targetOperator,
		TargetParallelism: targetParallelism,
	}
	resp, err := client.Rescale(context.Background(), rescaleConfig)
	if err != nil {
		log.Fatalf("Failed to rescale the job: %v", err)
	}

	// Print the response
	log.Printf("Job rescale response: %v\n", resp.Info)
}

// Connect to Coordinator
func connectCoordinator(configPath string) pb.APIServiceClient {

	// Read config from config file
	config := configuration.ReadConfig(configPath)

	// Connect to the coordinator API service
	conn, err := grpc.NewClient(
		config.CoordinatorAPIAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("Failed to connect to the Coordinator API service: %v", err)
	}
	return pb.NewAPIServiceClient(conn)
}
