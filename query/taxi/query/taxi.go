package taxi

import (
	"sort"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/query/taxi/models"
)

// Define the taxi frequent route dataflow
// Input windowDuration: duration of the tumbling window
func CreateTaxiDataFlow(windowDuration time.Duration) *dataflow.Dataflow {

	// Initialize a new dataflow
	df := dataflow.NewDataflow()

	/**************************************************************************
							1. Define source operator
	- Use TaxiTripFileSource() or TaxiTripSourceForTest() defined in utils.go
	  to create the source operator:
	  - TaxiTripFileSource() reads dataset from csv file. This is for you to
	    test your query with the real-world dataset and is NOT used for
		submission.
	  - TaxiTripSourceForTest() generates the synthetic taxi trip data for test
	    purposes. YOU SHOULD SUBMIT YOUR QUERY USING THIS SOURCE to pass the
		provided test case.
	- Assign timestamp and watermark for the source operator
	  - Use V7 (dropoffDatetime) as the event time.
	  - You can set WatermarkInterval to 200ms and maxAllowedDelay to 0. We
	    will discuss event time and watermark concepts in the following
		discussions and lectures.
	- Set parallelism as 1 for the source operator.
	- Add the source operator to the dataflow.
	**************************************************************************/

	// TODO: your code here
	source := TaxiTripFileSource()
	// source := TaxiTripSourceForTest()

	// constants for WatermarkInterval
	WATERMARK_INTERVAL := 200 * time.Millisecond
	MAX_ALLOWED_DELAY := 0 * time.Millisecond

	// assign timestamp and watermark for source operator
	timestampAssigner := timestampAssigner.NewTimestampAssigner(
		func(trip *models.TaxiTrip) int64 {
			return trip.V7
		},
	)
	source.AssignTimestampAndWatermark(timestampAssigner, WATERMARK_INTERVAL, MAX_ALLOWED_DELAY)

	// set parallelsim as 1, and add source to the dataflow
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	/**************************************************************************
			    2. Define a FlatMap operator to calculate route IDs
	- Input type: TaxiTrip (defined in models/models.go)
	- Output type: Route (defined in models/models.go)
	- Calculate the cell IDs for pickup and dropoff locations using GetCellID
	  function defined in utils.go.
	- Drop the taxi trip record if either pickup or dropoff location is
	  outside the area of interest.
	- Create a Route object(defined in models/models.go) for each valid taxi
	  trip record. Calculate unique routeId for each route using formula:
	  routeId = 90600*startCellId + endCellId
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here
	flatmap := dataflow.NewFlatmap[*models.TaxiTrip, *models.Route](
		"flatmapRouteCalc",
		func(trip *models.TaxiTrip, co collector.Collector) {
			// call GetCellID to calculate the cell IDS for pickup and dropoff
			startCellID, isValidStart := GetCellID(trip.V11, trip.V12)
			endCellID, isValidEnd := GetCellID(trip.V13, trip.V14)

			// return if record is outside area of interest
			if !isValidStart || !isValidEnd {
				return
			}

			// else calculate routeId
			routeId := 90600*startCellID + endCellID

			// Create Route object and emit
			route := &models.Route{
				V1: startCellID,
				V2: endCellID,
				V3: routeId,
			}

			co.Emit(route)
		},
	)

	// set parallelism as 1, add operator to dataflow
	flatmap.SetParallelism(1)
	dataflow.AddOperator(df, flatmap)

	/**************************************************************************
		   3. Define the tumbling window to calculate route frequency
	- Input type: Route (defined in models/models.go)
	- Output type: tuple.Tuple2[int64, int64] (routeId, routeFrequency)
	- Partition the input stream by routeId (KeyBy function).
	- Define the Aggregator and use ValueState to track/accumulate the frequency
	  of each route within each tumbling window.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	// Route (Tuple3): V1=startCellId, V2=endCellId, V3=routeId
	// Partition input stream by routeId
	keyAssignerT1 := keyAssigner.NewKeyAssigner(
		func(route *models.Route) int64 {
			return route.V3
		},
	)

	// define the aggregator, use Valuestate to track, accumulate frequency of each route
	aggregatorT1 := dataflow.NewAggregator(
		// Create empty counter
		func() *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			initialState := tuple.NewTuple2(int64(0), int64(0))
			return stateType.NewValueState(initialState)
		},

		// Process each incoming route
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]], route *models.Route) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			val, _ := acc.Get()
			val.V1 = route.V3
			val.V2 += 1
			acc.Set(val)
			return acc
		},

		// Return final result when window closes Input: Route (Tuple3), Output: Tuple2
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]]) *tuple.Tuple2[int64, int64] {
			val, _ := acc.Get()
			return val
		},

		// merge
		func(
			acc1 *stateType.ValueState[*tuple.Tuple2[int64, int64]],
			acc2 *stateType.ValueState[*tuple.Tuple2[int64, int64]],
		) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {

			val1, exists1 := acc1.Get()
			val2, exists2 := acc2.Get()

			if !exists1 {
				acc1.Set(val2)
				return acc1
			}
			if !exists2 {
				return acc1
			}

			val1.V2 += val2.V2
			acc1.Set(val1)
			return acc1
		},
	)

	// define the TumblingWindow operator
	tumblingWindow1 := dataflow.NewTumblingWindow("routeFrequency", keyAssignerT1, aggregatorT1, windowDuration)
	tumblingWindow1.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow1)

	/**************************************************************************
		4. Define the tumbling window to calculate top 3 frequent routes
	- Input type: output type you defined in previous tumbling window
	- Output type: tuple.Tuple4[int64,int64, int64, int64] (window ending time
	  and top 3 routeIds in decreasing order).
	- Partition the input stream by window ending time (KeyBy function). You can
	  use t.GetTimestamp() to get window ending time for input t.
	- Define the Aggregator and use ValueState to track the top 3 frequent
	  routes within each tumbling window. If there's not enough routes, you can
	  use routeId 0 to fill the output. If two routes have the same frequency,
	  the route with the larger RouteId should be ranked higher to ensure
	  deterministic results.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  same passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	keyAssignerT2 := keyAssigner.NewKeyAssigner(
		func(routeFrequency *tuple.Tuple2[int64, int64]) int64 {
			return routeFrequency.GetTimestamp()
		},
	)

	type routeCount struct {
		routeId int64
		count   int64
	}

	/*
	   Tuple7 State Structure:
	   V1 = windowEndTime
	   V2 = route1_id,  V3 = route1_count
	   V4 = route2_id,  V5 = route2_count
	   V6 = route3_id,  V7 = route3_count
	*/

	// helper method to read state into a slice of up to 3 routes.
	extractToSlice := func(st *tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]) []routeCount {
		top3Slice := make([]routeCount, 0, 3)
		if st.V3 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V2, count: st.V3})
		}
		if st.V5 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V4, count: st.V5})
		}
		if st.V7 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V6, count: st.V7})
		}
		return top3Slice
	}

	// helper method to write slice back into Tuple 7
	sliceToTuple := func(windowEnd int64, top []routeCount) *tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64] {
		st := tuple.NewTuple7(
			windowEnd,
			int64(0), int64(0),
			int64(0), int64(0),
			int64(0), int64(0),
		)

		for i := 0; i < len(top) && i < 3; i++ {
			switch i {
			case 0:
				st.V2, st.V3 = top[i].routeId, top[i].count
			case 1:
				st.V4, st.V5 = top[i].routeId, top[i].count
			case 2:
				st.V6, st.V7 = top[i].routeId, top[i].count
			}
		}
		return st
	}

	aggregatorT2 := dataflow.NewAggregator(
		func() *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			initialState := tuple.NewTuple7(int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0))
			return stateType.NewValueState(initialState)
		},

		// add
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], routeFrequency *tuple.Tuple2[int64, int64]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			currentState, _ := acc.Get()

			if currentState.V1 == 0 {
				windowEndTime := routeFrequency.GetTimestamp()
				currentState.V1 = windowEndTime
			}

			// extract new route info and append
			existingRoutes := extractToSlice(currentState)
			existingRoutes = append(existingRoutes, routeCount{
				routeId: routeFrequency.V1,
				count:   routeFrequency.V2,
			})

			// sort the slice to update ranking
			sort.Slice(existingRoutes, func(i, j int) bool {
				if existingRoutes[i].count != existingRoutes[j].count {
					return existingRoutes[i].count > existingRoutes[j].count
				}
				return existingRoutes[i].routeId > existingRoutes[j].routeId
			})

			// truncate, leaving only the top 3 again.
			if len(existingRoutes) > 3 {
				existingRoutes = existingRoutes[:3]
			}

			// call helper to convert slice to tuple7
			acc.Set(sliceToTuple(currentState.V1, existingRoutes))
			return acc
		},

		// output
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *tuple.Tuple4[int64, int64, int64, int64] {
			currentState, _ := acc.Get()
			return tuple.NewTuple4(currentState.V1, currentState.V2, currentState.V4, currentState.V6)
		},

		// merge
		func(acc1 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], acc2 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			state1, _ := acc1.Get()
			state2, _ := acc2.Get()

			windowTime := state1.V1
			if windowTime == 0 {
				windowTime = state2.V1
			}

			allRoutes := extractToSlice(state1)
			routesFromState2 := extractToSlice(state2)

			// merge the two slices
			for i := 0; i < len(routesFromState2); i++ {
				allRoutes = append(allRoutes, routesFromState2[i])
			}

			// sort the slice to update top 3 and truncate to leave only top 3
			sort.Slice(allRoutes, func(i, j int) bool {
				if allRoutes[i].count != allRoutes[j].count {
					return allRoutes[i].count > allRoutes[j].count
				}
				return allRoutes[i].routeId > allRoutes[j].routeId
			})

			if len(allRoutes) > 3 {
				allRoutes = allRoutes[:3]
			}

			acc1.Set(sliceToTuple(windowTime, allRoutes))
			return acc1
		},
	)

	// Create the tumbling window operator
	tumblingWindow2 := dataflow.NewTumblingWindow("routeRanking", keyAssignerT2, aggregatorT2, windowDuration)
	tumblingWindow2.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow2)

	/**************************************************************************
							5. Define sink operator
	- Input type: output type you defined in previous tumbling window
	- Use the sink function defined in utils.go to create the sink operator:
	  - DummySink(): a do-nothing sink for deployment/testing purpose (Not for
	    submission).
	  - SinkForTest(): a sink function that collects results into a global
	    variable for correctness checking. YOU SHOULD SUBMIT YOUR QUERY
		USING THIS SINK to pass the provided test case.
	- Set parallelism as 1 for the sink operator.
	- Add the sink operator to the dataflow.
	**************************************************************************/

	// TODO: your code here
	//sink := DummySink()
	sink := SinkForTest()
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	/**************************************************************************
						6. Connect the operators using streams
	- Use dataflow.Add1To1Stream function to connect the operators defined in
	  previous steps.
	- Ensure the data types of connected operators match.
	**************************************************************************/

	// TODO: your code here
	dataflow.Add1To1Stream(df, source, flatmap)
	dataflow.Add1To1Stream(df, flatmap, tumblingWindow1)
	dataflow.Add1To1Stream(df, tumblingWindow1, tumblingWindow2)
	dataflow.Add1To1Stream(df, tumblingWindow2, sink)

	return df
}

func CreateTaxiCSVDataFlow(windowDuration time.Duration) *dataflow.Dataflow {
	df := dataflow.NewDataflow()

	source := TaxiTripFileSource()
	WATERMARK_INTERVAL := 200 * time.Millisecond
	MAX_ALLOWED_DELAY := 0 * time.Millisecond
	tsAssigner := timestampAssigner.NewTimestampAssigner(
		func(trip *models.TaxiTrip) int64 {
			return trip.V7
		},
	)
	source.AssignTimestampAndWatermark(tsAssigner, WATERMARK_INTERVAL, MAX_ALLOWED_DELAY)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	/**************************************************************************
			    2. Define a FlatMap operator to calculate route IDs
	- Input type: TaxiTrip (defined in models/models.go)
	- Output type: Route (defined in models/models.go)
	- Calculate the cell IDs for pickup and dropoff locations using GetCellID
	  function defined in utils.go.
	- Drop the taxi trip record if either pickup or dropoff location is
	  outside the area of interest.
	- Create a Route object(defined in models/models.go) for each valid taxi
	  trip record. Calculate unique routeId for each route using formula:
	  routeId = 90600*startCellId + endCellId
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here
	flatmap := dataflow.NewFlatmap[*models.TaxiTrip, *models.Route](
		"flatmapRouteCalc",
		func(trip *models.TaxiTrip, co collector.Collector) {
			// call GetCellID to calculate the cell IDS for pickup and dropoff
			startCellID, isValidStart := GetCellID(trip.V11, trip.V12)
			endCellID, isValidEnd := GetCellID(trip.V13, trip.V14)

			// return if record is outside area of interest
			if !isValidStart || !isValidEnd {
				return
			}

			// else calculate routeId
			routeId := 90600*startCellID + endCellID

			// Create Route object and emit
			route := &models.Route{
				V1: startCellID,
				V2: endCellID,
				V3: routeId,
			}

			co.Emit(route)
		},
	)

	// set parallelism as 1, add operator to dataflow
	flatmap.SetParallelism(1)
	dataflow.AddOperator(df, flatmap)

	/**************************************************************************
		   3. Define the tumbling window to calculate route frequency
	- Input type: Route (defined in models/models.go)
	- Output type: tuple.Tuple2[int64, int64] (routeId, routeFrequency)
	- Partition the input stream by routeId (KeyBy function).
	- Define the Aggregator and use ValueState to track/accumulate the frequency
	  of each route within each tumbling window.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	// TODO: your code here

	// Route (Tuple3): V1=startCellId, V2=endCellId, V3=routeId
	// Partition input stream by routeId
	keyAssignerT1 := keyAssigner.NewKeyAssigner(
		func(route *models.Route) int64 {
			return route.V3
		},
	)

	// define the aggregator, use Valuestate to track, accumulate frequency of each route
	aggregatorT1 := dataflow.NewAggregator(
		// Create empty counter
		func() *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			initialState := tuple.NewTuple2(int64(0), int64(0))
			return stateType.NewValueState(initialState)
		},

		// Process each incoming route
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]], route *models.Route) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {
			val, _ := acc.Get()
			val.V1 = route.V3
			val.V2 += 1
			acc.Set(val)
			return acc
		},

		// Return final result when window closes Input: Route (Tuple3), Output: Tuple2
		func(acc *stateType.ValueState[*tuple.Tuple2[int64, int64]]) *tuple.Tuple2[int64, int64] {
			val, _ := acc.Get()
			return val
		},

		// merge
		func(
			acc1 *stateType.ValueState[*tuple.Tuple2[int64, int64]],
			acc2 *stateType.ValueState[*tuple.Tuple2[int64, int64]],
		) *stateType.ValueState[*tuple.Tuple2[int64, int64]] {

			val1, exists1 := acc1.Get()
			val2, exists2 := acc2.Get()

			if !exists1 {
				acc1.Set(val2)
				return acc1
			}
			if !exists2 {
				return acc1
			}

			val1.V2 += val2.V2
			acc1.Set(val1)
			return acc1
		},
	)

	// define the TumblingWindow operator
	tumblingWindow1 := dataflow.NewTumblingWindow("routeFrequency", keyAssignerT1, aggregatorT1, windowDuration)
	tumblingWindow1.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow1)

	/**************************************************************************
		4. Define the tumbling window to calculate top 3 frequent routes
	- Input type: output type you defined in previous tumbling window
	- Output type: tuple.Tuple4[int64,int64, int64, int64] (window ending time
	  and top 3 routeIds in decreasing order).
	- Partition the input stream by window ending time (KeyBy function). You can
	  use t.GetTimestamp() to get window ending time for input t.
	- Define the Aggregator and use ValueState to track the top 3 frequent
	  routes within each tumbling window. If there's not enough routes, you can
	  use routeId 0 to fill the output. If two routes have the same frequency,
	  the route with the larger RouteId should be ranked higher to ensure
	  deterministic results.
	- Define the tumbling window using the KeyBy function, Aggregator, and the
	  same passed-in windowDuration as parameters.
	- Set parallelism as 1 for this operator.
	- Add the operator to the dataflow.
	**************************************************************************/

	keyAssignerT2 := keyAssigner.NewKeyAssigner(
		func(routeFrequency *tuple.Tuple2[int64, int64]) int64 {
			return routeFrequency.GetTimestamp()
		},
	)

	type routeCount struct {
		routeId int64
		count   int64
	}

	/*
	   Tuple7 State Structure:
	   V1 = windowEndTime
	   V2 = route1_id,  V3 = route1_count
	   V4 = route2_id,  V5 = route2_count
	   V6 = route3_id,  V7 = route3_count
	*/

	// helper method to read state into a slice of up to 3 routes.
	extractToSlice := func(st *tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]) []routeCount {
		top3Slice := make([]routeCount, 0, 3)
		if st.V3 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V2, count: st.V3})
		}
		if st.V5 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V4, count: st.V5})
		}
		if st.V7 > 0 {
			top3Slice = append(top3Slice, routeCount{routeId: st.V6, count: st.V7})
		}
		return top3Slice
	}

	// helper method to write slice back into Tuple 7
	sliceToTuple := func(windowEnd int64, top []routeCount) *tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64] {
		st := tuple.NewTuple7(
			windowEnd,
			int64(0), int64(0),
			int64(0), int64(0),
			int64(0), int64(0),
		)

		for i := 0; i < len(top) && i < 3; i++ {
			switch i {
			case 0:
				st.V2, st.V3 = top[i].routeId, top[i].count
			case 1:
				st.V4, st.V5 = top[i].routeId, top[i].count
			case 2:
				st.V6, st.V7 = top[i].routeId, top[i].count
			}
		}
		return st
	}

	aggregatorT2 := dataflow.NewAggregator(
		func() *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			initialState := tuple.NewTuple7(int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0))
			return stateType.NewValueState(initialState)
		},

		// add
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], routeFrequency *tuple.Tuple2[int64, int64]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			currentState, _ := acc.Get()

			if currentState.V1 == 0 {
				windowEndTime := routeFrequency.GetTimestamp()
				currentState.V1 = windowEndTime
			}

			// extract new route info and append
			existingRoutes := extractToSlice(currentState)
			existingRoutes = append(existingRoutes, routeCount{
				routeId: routeFrequency.V1,
				count:   routeFrequency.V2,
			})

			// sort the slice to update ranking
			sort.Slice(existingRoutes, func(i, j int) bool {
				if existingRoutes[i].count != existingRoutes[j].count {
					return existingRoutes[i].count > existingRoutes[j].count
				}
				return existingRoutes[i].routeId > existingRoutes[j].routeId
			})

			// truncate, leaving only the top 3 again.
			if len(existingRoutes) > 3 {
				existingRoutes = existingRoutes[:3]
			}

			// call helper to convert slice to tuple7
			acc.Set(sliceToTuple(currentState.V1, existingRoutes))
			return acc
		},

		// output
		func(acc *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *tuple.Tuple4[int64, int64, int64, int64] {
			currentState, _ := acc.Get()
			return tuple.NewTuple4(currentState.V1, currentState.V2, currentState.V4, currentState.V6)
		},

		// merge
		func(acc1 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]], acc2 *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]]) *stateType.ValueState[*tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]] {
			state1, _ := acc1.Get()
			state2, _ := acc2.Get()

			windowTime := state1.V1
			if windowTime == 0 {
				windowTime = state2.V1
			}

			allRoutes := extractToSlice(state1)
			routesFromState2 := extractToSlice(state2)

			// merge the two slices
			for i := 0; i < len(routesFromState2); i++ {
				allRoutes = append(allRoutes, routesFromState2[i])
			}

			// sort the slice to update top 3 and truncate to leave only top 3
			sort.Slice(allRoutes, func(i, j int) bool {
				if allRoutes[i].count != allRoutes[j].count {
					return allRoutes[i].count > allRoutes[j].count
				}
				return allRoutes[i].routeId > allRoutes[j].routeId
			})

			if len(allRoutes) > 3 {
				allRoutes = allRoutes[:3]
			}

			acc1.Set(sliceToTuple(windowTime, allRoutes))
			return acc1
		},
	)

	// Create the tumbling window operator
	tumblingWindow2 := dataflow.NewTumblingWindow("routeRanking", keyAssignerT2, aggregatorT2, windowDuration)
	tumblingWindow2.SetParallelism(1)
	dataflow.AddOperator(df, tumblingWindow2)

	/**************************************************************************
							5. Define sink operator
	- Input type: output type you defined in previous tumbling window
	- Use the sink function defined in utils.go to create the sink operator:
	  - DummySink(): a do-nothing sink for deployment/testing purpose (Not for
	    submission).
	  - SinkForTest(): a sink function that collects results into a global
	    variable for correctness checking. YOU SHOULD SUBMIT YOUR QUERY
		USING THIS SINK to pass the provided test case.
	- Set parallelism as 1 for the sink operator.
	- Add the sink operator to the dataflow.
	**************************************************************************/

	sink := DummySink()
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, flatmap)
	dataflow.Add1To1Stream(df, flatmap, tumblingWindow1)
	dataflow.Add1To1Stream(df, tumblingWindow1, tumblingWindow2)
	dataflow.Add1To1Stream(df, tumblingWindow2, sink)

	return df
}
