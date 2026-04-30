package configuration

import (
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"

	"gopkg.in/yaml.v3"
)

func getConfigPath() string {
	_, filename, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(filename), "../../config.yaml")
}

func ReadConfig(configPath string) *Configuration {
	// Open the YAML configuration file
	file, err := os.Open(configPath)
	if err != nil {
		log.Fatalf("failed to open file: %v\n", err)
	}
	defer file.Close()

	// Read the contents of the file into a byte slice
	yfile, err := io.ReadAll(file)
	if err != nil {
		log.Fatalf("failed to read file: %v\n", err)
	}

	// Create a default instance of Configuration
	config := Default()

	// Unmarshal the YAML data into the config struct
	err = yaml.Unmarshal(yfile, config)
	if err != nil {
		log.Fatalf("failed to unmarshal YAML: %v\n", err)
	}

	return config
}
