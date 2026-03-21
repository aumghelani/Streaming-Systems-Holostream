package main

import (
    "fmt"
    "os"

    "github.com/CS-551/HoloStream/api/collector"
    "github.com/CS-551/HoloStream/api/tuple" 
    rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
    models "github.com/CS-551/HoloStream/query/test/models"
    testSource "github.com/CS-551/HoloStream/query/test/sourceFunc"
)

type GoCodeCollector struct {
    collector.Collector 
    file *os.File
}

func (c *GoCodeCollector) Emit(record tuple.Tuple) {
    rec, ok := record.(*models.TestRecord)
    if !ok {
        return
    }
    fmt.Fprintf(c.file, "\t{V1: %d, V2: %d, V3: %d},\n", rec.V1, rec.V2, rec.V3)
}

func main() {
    rates := []int{1000}
	limiter := rateLimiter.NewRateLimiter(rates, []int{999999})
    // FILE 1: HIGH REUSE
    highFile, err := os.Create("high_reuse_dataset.go")
    if err != nil {
        panic(fmt.Sprintf("Failed to create high reuse file: %v", err))
    }
    
    fmt.Fprintln(highFile, "package test\n\nimport models \"github.com/CS-551/HoloStream/query/test/models\"")
    fmt.Fprintln(highFile, "var HighReuseData = []*models.TestRecord{")
    
    myCollectorHigh := &GoCodeCollector{file: highFile}
    generatorHigh := testSource.TestSourceFunc(limiter, "high", 2000)
    generatorHigh(myCollectorHigh)
    
    fmt.Fprintln(highFile, "}")
    highFile.Close() 

    //  FILE 2: LOW REUSE 
    lowFile, err := os.Create("low_reuse_dataset.go")
    if err != nil {
        panic(fmt.Sprintf("Failed to create low reuse file: %v", err))
    }
    
    fmt.Fprintln(lowFile, "package test\n\nimport models \"github.com/CS-551/HoloStream/query/test/models\"")
    fmt.Fprintln(lowFile, "var LowReuseData = []*models.TestRecord{")
    
    myCollectorLow := &GoCodeCollector{file: lowFile}
    generatorLow := testSource.TestSourceFunc(limiter, "low", 2000)
    generatorLow(myCollectorLow)
    
    fmt.Fprintln(lowFile, "}")
    lowFile.Close() 

    fmt.Println("Generated datasets: high_reuse_dataset.go and low_reuse_dataset.go")
}