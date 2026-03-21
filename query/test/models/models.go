package models

import (
	"github.com/CS-551/HoloStream/api/tuple"
)

type TestRecord = tuple.Tuple3[
	int64,		// V1: key
	int64,		// V2: dummy value
	int64,		// V3: timestamp
]
