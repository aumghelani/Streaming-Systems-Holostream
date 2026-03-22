package taxiFileSource

import (
	"bufio"
	"encoding/csv"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/tuple"
	ratelimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	"github.com/CS-551/HoloStream/query/taxi/models"
)

func TaxiFileSourceFunc[OUT tuple.Tuple](
	RateLimiter *ratelimiter.RateLimiter,
	// How many events to generate, 0 means infinite
	numEvents int64,
	// Whether to use rate limiting
	useRatelimit bool,
	filePath string,
) func(collector.Collector) {
	return func(co collector.Collector) {
		// Open the file, and create a csv reader using buffered reader
		// for better performance.
		file, err := os.Open(filePath)
		if err != nil {
			log.Fatalln("Failed to opern file", err)
		}
		reader := bufio.NewReader(file)
		csvReader := csv.NewReader(reader)

		// Read the header line
		_, err = csvReader.Read()
		if err != nil {
			log.Fatalln("Failed to read taix csv", err)
		}
		// Read all taxiTrip events into memory
		records, err := csvReader.ReadAll()
		var totalEvents []models.TaxiTrip
		timeLayout := "2006-01-02 15:04:05"
		baseTime, _ := time.Parse(timeLayout, "2013-01-01 00:00:00")
		// In this dataset, some record is not complete, we just skip those
		for _, record := range records {
			medallion := record[0]
			hackLicense := record[1]
			vendorID := record[2]
			rateCode, err := strconv.ParseInt(record[3], 10, 64)
			if err != nil {
				continue
			}
			storeAndFwdFlag := record[4]
			pickupTime, err := time.Parse(timeLayout, record[5])
			if err != nil {
				continue
			}
			pickupDatetime := pickupTime.Sub(baseTime)
			dropoffTime, err := time.Parse(timeLayout, record[6])
			if err != nil {
				continue
			}
			dropoffDatetime := dropoffTime.Sub(baseTime)
			passengerCount, err := strconv.ParseInt(record[7], 10, 64)
			if err != nil {
				continue
			}
			tripTimeSecs, err := strconv.ParseInt(record[8], 10, 64)
			if err != nil {
				continue
			}
			tripDistance, err := strconv.ParseFloat(record[9], 64)
			if err != nil {
				continue
			}
			pickupLongitude, err := strconv.ParseFloat(record[10], 64)
			if err != nil {
				continue
			}
			pickupLatitude, err := strconv.ParseFloat(record[11], 64)
			if err != nil {
				continue
			}
			dropoffLongitude, err := strconv.ParseFloat(record[12], 64)
			if err != nil {
				continue
			}
			dropoffLatitude, err := strconv.ParseFloat(record[13], 64)
			if err != nil {
				continue
			}
			taxiTripEvent := models.TaxiTrip{
				V1:  medallion,
				V2:  hackLicense,
				V3:  vendorID,
				V4:  rateCode,
				V5:  storeAndFwdFlag,
				V6:  pickupDatetime.Nanoseconds(),
				V7:  dropoffDatetime.Nanoseconds(),
				V8:  passengerCount,
				V9:  tripTimeSecs,
				V10: tripDistance,
				V11: pickupLongitude,
				V12: pickupLatitude,
				V13: dropoffLongitude,
				V14: dropoffLatitude,
			}
			totalEvents = append(totalEvents, taxiTripEvent)
		}
		if err != nil {
			panic(err)
		}

		totalEventNumber := len(totalEvents)
		outputEventNumber := 0
		eventIndex := 0
		timeBase := int64(0)
		if useRatelimit {
			for {
				// StartTimestamp of this time interval
				startTimestamp := time.Now()
				// RateLimit in this intervals
				targetEventNum := RateLimiter.GetRateLimit()
				// Total number of event generated in this time interval
				currentEvent := 0
				// Keep generating events till we reach the rate limit
				for currentEvent < targetEventNum {
					outputEvent := totalEvents[eventIndex]
					// Take the first event's timestamp as basetime:0
					outputEvent.V7 += timeBase - totalEvents[0].V7
					co.Emit(outputEvent.Copy())
					outputEventNumber++
					currentEvent++
					// Generate events in a loop
					eventIndex++
					if eventIndex == totalEventNumber {
						eventIndex = 0
						// Make sure that the timestamp is always increasing
						timeBase += totalEvents[totalEventNumber-1].V7 - totalEvents[0].V7 + 1
					}

					// Check if we already generated all events we need
					if outputEventNumber == int(numEvents) &&
						int(numEvents) != 0 {
						log.Println("source has generated all records")
						return
					}
				}

				currentTimestamp := time.Now()
				elapsed := currentTimestamp.Sub(startTimestamp)

				if elapsed < time.Second {
					// Sleep during the rest time of this time interval
					time.Sleep(time.Second - elapsed)

				}
				RateLimiter.Interval++
			}
		} else {
			for {
				outputEvent := totalEvents[eventIndex]
				// Take the first event's timestamp as basetime:0
				outputEvent.V7 += timeBase - totalEvents[0].V7
				co.Emit(outputEvent.Copy())
				outputEventNumber++
				// Generate events in a loop
				eventIndex++
				if eventIndex == totalEventNumber {
					eventIndex = 0
					timeBase += totalEvents[totalEventNumber-1].V7 - totalEvents[0].V7 + 1
				}
				if outputEventNumber == int(numEvents) && int(numEvents) != 0 {
					log.Println("source has generated all records")
					return
				}
			}
		}
	}
}
