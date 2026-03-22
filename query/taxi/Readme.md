## PS1: Streaming Query with Windows

In this assignment, you will get started with dataflow programming by implementing a streaming dataflow pipeline that processes a real-world dataset and extracts meaningful insights in real time. Specifically, you will be given a stream of New York City taxi events (e.g., pickup and drop-off records) as input. Your task is to design and implement a streaming query to:

> **Continuously compute the top 3 most frequent taxi routes within consecutive time windows**

For example, the query can report the top 3 routes for each hourly interval, such as 3–4 PM, 4–5 PM, 5–6 PM, and so on, outputting results in real time as new events arrive. This query logic is adapted from Query 1 of the [DEBS 2015 Grand Challenge](http://www.debs2015.org/call-grand-challenge.html).

## Learning Objectives

After completing this assignment, you should be able to:
- Design and implement basic streaming queries using dataflow programming APIs
- Use watermarks for event-time processing
- Partition input data by keys for data-parallel processing
- Define state dependencies for stateful computations
- Be familiar with event-time window semantics (e.g., tumbling windows)
- Validate the query implementation with end-to-end tests

## Code Structure

The code you need is under `HoloStream/query/taxi` folder:
```
taxi/
├── fileSourceFunc/
│   ├── fileSourceFunc.go      # Utils to produce source input records from files
├── models/
│   ├── models.go              # Event types used in this query
├── query/
│   ├── taxi_test.go           # Test for this experiment
│   ├── taxi.go                # Query implementation (your code)
|   ├── testData.go            # Input data for test
│   └── utils.go               # Utils you need to implement the query
├── tripData/
│   ├── taxi_trips.csv         # Dataset for file source (this is not needed by the test - just for you to play with real-world dataset)   
└── README.md                  # This file
```

## Query details

### Concepts

- Cell:
The interested city area is partitioned into cells. Each cell is a square 500 m × 500 m area, uniquely identified by a cell ID. Cell IDs are defined as follows: the first cell (centered at 41.474937, −74.913585 in Barryville) is identified as cell 1.1. Cell numbers increase towards the east and south, with the shift to the east being the first and the shift to the south the second component of the cell; for example, cell 3.7 is 2 cells east and 6 cells south of cell 1.1. The overall grid expands 150 km south and 150 km east from cell 1.1, with cell 300.300 being the last cell in the grid. All trips starting or ending outside this area are treated as outliers and must not be considered in the result computation.

- Route:
A route is represented by a unique Route ID, calculated from the starting grid cell and the ending grid cell.
```
routeId = 90600*startCellId + endCellId
```

### Input type (output record of the source operator)

Each input record represents a taxi route:
```
type TaxiTrip = tuple.Tuple14[
	string,  // V1: medallion         - an md5sum of the identifier of the taxi - vehicle bound
	string,  // V2: hackLicense       - an md5sum of the identifier for the taxi license
	string,  // V3: vendorID          - ID of the taxi technology provider
	int64,   // V4: rateCode          - final rate code applied to the trip
	string,  // V5: storeAndFwdFlag   - Indicates if the trip record was stored in vehicle memory
	int64,   // V6: pickupDatetime    - Unix timestamp recorded at the start of the trip
	int64,   // V7: dropoffDatetime   - Unix timestamp recorded at the end of the trip
	int64,   // V8: passengerCount    - total number of passengers
	int64,   // V9: tripTimeSecs      - total duration of the trip in seconds
	float64, // V10: tripDistance     - total distance of the trip in miles
	float64, // V11: pickupLongitude  - longitude coordinate of the pickup location
	float64, // V12: pickupLatitude   - latitude coordinate of the pickup location
	float64, // V13: dropoffLongitude - longitude coordinate of the drop-off location
	float64, // V14: dropoffLatitude  - latitude coordinate of the drop-off location
]
```

### Output type (input record of the sink operator)

Window ending timestamp and top 3 routeIds in decreasing order, If two routes have the same frequency, the route with the larger RouteId should be ranked higher to ensure deterministic results.

```
tuple.Tuple4[
	int64, // V1: Window ending timestamp 
	int64, // V2: Most frequent routeID for this tumblingWindow
	int64, // V3: Second frequent routeID for this tumblingWindow
	int64, // V4: Third frequent routeID for this tumblingWindow
]
```

### Query Structure

We provide the following query structure for a possible implementation. Note: there might be other implementations to produce the same output.

```mermaid
flowchart LR
    Source --> Flatmap --> TumblingWindow1-->TumblingWindow2 --> Sink
```

- Flatmap:
Calculate start_cell_id, end_cell_id and routeId based on pickupLongitude, pickupLatitude, dropoffLongitude, dropoffLatitude for each input event. If the pickup or dropoff location falls outside the 300 × 300 grid, the event should be filtered out.

- TumblingWindow1:
Partition the input stream by routeId (KeyBy), and count the presence of each route within each time window. 

- TumblingWindow2:
Partition the input stream by window ending time (KeyBy), and output the global top 3 most frequent routes with each time window. The window duration of TumblingWindow2 should be same as TumblingWindow1 to generate consistent results.


### End-to-end test
Test your query implementation with the e2e test provided in taxi_test.go. To enable the test, plug in the provided TaxiTripSourceForTest() for your source operator, and SinkForTest() for your sink operator (in utils.go).
Also, make sure that the parallelism of all your operators is set to 1.

```bash
go test -v ./query/taxi/query
```

Recommended: you can also run the test by clicking 'run test' button above the test in VSCode editor


## Submission instructions

- Do not modify the provided code skeleton - only add your code under 'TODO: your code here'
- Only submit the taxi.go file to Gradescope.
- Make sure your code uses test source (TaxiTripSourceForTest) and sink function (SinkForTest) defined in utils.go to pass the provided test case.
- (Optional) Code should be well-formatted (e.g. `golines --shorten-comments -m 80 -w .`)


## Basics: Operator introduction and event time processing

We introduce FlatMap and TumblingWindow operators that are needed in this assignment.

### FlatMap

FlatMap operator takes one input stream and outputs one output stream. For each input element, it can produce zero, one, or multiple elements.

Example: A FlatMap operator can split sentences to words:

```go
// NewFlatmap() takes 2 parameters:
// 1. User defined operator name as the operator identifier
// 2. UDF that takes 1 input element and the Collector interface for outputs

// The input and output event type are specified by the 1st and 2nd generic data types:
// Input type (sentence): *tuple.Tuple1[string]
// Output type (word): *tuple.Tuple1[string]
flatmap := dataflow.NewFlatmap[*tuple.Tuple1[string], *tuple.Tuple1[string]](
		"flatmap",
		func(in *tuple.Tuple1[string], co collector.Collector) {

			// Take the input sentence, and split it by ' ' into words
			words := strings.Split(in.V1, " ")

			// Use Collector Emit() API to output words
			for _, word := range words {
				co.Emit(&tuple.Tuple1[string]{
					V1: word,
				})
			}
		},
	)
```

### TumblingWindow

Window-based computation is a fundamental capability in stream processing semantics. There are three major types of window semantics commonly used in stream processing systems:

- **Tumbling windows**: Divide the input stream into non-overlapping, fixed-size intervals, where each event belongs to exactly one window.
- **Sliding windows**: Use a fixed window size but overlap in time, allowing events to contribute to multiple windows as the window advances by a configurable slide interval.
- **Session windows**: Are data-driven and form variable-length windows based on periods of activity separated by a specified inactivity gap, grouping related events into sessions.

In this assignment, you are expected to use tumbling windows to aggregate input events. We introduce the TumblingWindow operator as follows.

The TumblingWindow operator takes one input stream and produces one output stream. All input elements are assigned to their corresponding time windows based on event timestamps and are eventually aggregated according to user-defined logic. A TumblingWindow is defined by a fixed window duration (e.g., 10s, 30min, 1h).

Compared to the FlatMap operator, which is stateless and does not maintain internal state or historical data, TumblingWindow is a stateful operator that maintains internal state for final aggregation.

Example: A TumblingWindow operator that counts the number of events with the same key (tuple1.V1) every 1min.

```go
// 1. Define the KeyAssigner
// All stateful operators require a KeyAssigner to identify the key field from the input record. This key is used to partition the input stream for data-parallel processing and correlate the input record with its dependent state
// Given the input record with data type *tuple.Tuple1[string], the assigner below identifies the 1st field (also the only field) tuple.V1 as the key of the record
keyAssigner := ka.NewKeyAssigner(
    func(in *tuple.Tuple1[string]) string {
        return in.V1
    },
)

// 2. Define the Aggregator to aggregate all records that have the same key and fall into the same time window
/*
// Define an Aggregator requires 4 methods:
type Aggregator[IN, OUT tuple.Tuple, ACC stateType.StateType] struct {

	// Allocate and initialize a new accumulator
	NewFunc func() ACC

	// Given existing accumulator and a new input record, return the updated
	// accumulator - it defines how to update exisitng accumulator with new
	// input record.
	// [Best Practice] Modify and return the passed-in accumulator to avoid
	// unnecessary memory allocation. However, it's also safe to return a new
	// accumulator.
	AddFunc func(ACC, IN) ACC

	// Output the final result when the accumulator is ready to be emitted.
	// [Best Practice] If OUT and ACC.InternalTuple are of the same type, just
	// return the InternalTuple field directly. However, it's also ok to
	// allocate a new OUT tuple. It's necessary to allocate a new OUT tuple if
	// OUT and ACC.InternalTuple are of different types.
	OutFunc func(ACC) OUT

	// Merge two accumulators and return the merged accumulator.
	// [Best Practice] Modify and return the first accumulator to avoid
	// unnecessary memory allocation. However, it's also safe to return a new
	// accumulator.
	MergeFunc func(ACC, ACC) ACC
}
*/
windowAggregator := dataflow.NewAggregator(
    // Init: Create initial state (counter starts at 0)
    func() *stateType.ValueState[*tuple.Tuple1[int64]] {
        return stateType.NewValueState(tuple.NewTuple1(int64(0)))
    },
    // Update: Increment the counter by 1 for every element received
    func(acc *stateType.ValueState[*tuple.Tuple1[int64]], t *tuple.Tuple1[string]) *stateType.ValueState[*tuple.Tuple1[int64]] {
        val, _ := acc.Get()
        val.V1 += 1
        acc.Set(val)
        return acc
    },
    // Output: Emit the final counter
    func(acc *stateType.ValueState[*tuple.Tuple1[int64]]) *tuple.Tuple1[int64] {
        val, _ := acc.Get()
        return val
    },
    // Merge: Sum up multiple accumulators
    func(acc1 *stateType.ValueState[*tuple.Tuple1[int64]], acc2 *stateType.ValueState[*tuple.Tuple1[int64]]) *stateType.ValueState[*tuple.Tuple1[int64]] {
        val1, _ := acc1.Get()
        val2, _ := acc2.Get()
        val1.V1 += val2.V1
        acc1.Set(val1)
        return acc1
    },
)

// 3. Define the TumblingWindow operator with 1min duration
tumblingWindow := dataflow.NewTumblingWindow(
    "tumblingWindow",
    keyAssigner,
    windowAggregator,
    60*time.Second,
)
```

### Event time assigner and watermark

To enable event-time awareness for all time-dependent computations (e.g., time-based windows), the source operator must identify the event time from input data records. This is achieved by defining a TimeAssigner for the source operator that extracts the event timestamp field from each data record.

To ensure time progress with out-of-order input data (e.g., records arriving out of order with respect to their creation time), the notion of the watermark—a special record with timestamp t flowing through the data channel—is introduced to indicate that all records with timestamps earlier than t have arrived. Watermarks ensure that time-sensitive operations can be correctly triggered (e.g., closing and firing a time window after all relevant records have been included). The source operator is also responsible for emitting watermark records.

Reading materials:
- [Event time and watermark](https://nightlies.apache.org/flink/flink-docs-master/docs/concepts/time/#event-time-and-watermarks)
- [Event time and watermark in Flink](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/learn-flink/streaming_analytics/)
- [Watermark generation strategy - periodic generator](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/#writing-a-periodic-watermarkgenerator)

The following example shows how to define the TimeAssigner and a WatermarkGenerator for a source operator in HoloStream. Specifically, for the output event type `*tuple.Tuple2[int64, int64]`, `Tuple2.V1 (int64)` is used as the event timestamp for each record. The source operator also generates watermarks at 500 ms intervals (wall-clock time), allowing a maximum event-time delay of 10 ms for out-of-order records.

```go
import ta "github.com/CS-551/HoloStream/api/timestampAssigner"

source := dataflow.NewSource[*tuple.Tuple2[int64, int64]](
		"source",
		func(co collector.Collector) {

			// Define record generation logic
			timeBase := int64(10)
			var timeStamp int64
			for {
				timeStamp = timeBase + int64(rand.Intn(10))
				co.Emit(&tuple.Tuple2[int64, int64]{
					V1: timeStamp,
					V2: int64(0),
				})
				timeBase += 10
			}
		},
)

// Define the timestamp assigner
tsAssigner := ta.NewTimestampAssigner(
		func(t *tuple.Tuple2[int64, int64]) int64 {
			// Identify the 1st field as the event timestamp
			return t.V1
		},
	)

// Attach the TimestampAssigner and WatermarkGenerator to the source operator
source.AssignTimestampAndWatermark(
	tsAssigner,
	// The source operator produces watermark records every 500ms wall clock time
	500*time.Millisecond,
	// Allow at most 10ms event time delay for out-of-order records to arrive
	10*time.Millisecond,
)
```

### Other operators and more examples

Please check `HoloStream/query/examples` and `HoloStream/test` dir for all examples about FlatMap, TumblingWindow, and Timestamp/Watermark assignment.


