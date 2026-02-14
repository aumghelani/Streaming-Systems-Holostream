package stateBackend_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/state/stateBackend"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
	"github.com/mus-format/mus-go/raw"
)

func createDummyConfig() *configuration.Configuration {
	return &configuration.Configuration{
		DataPlanePort:      "8787",
		PebbleDisableWAL:   true,
		PebbleMemTableSize: 67108864,
		PebbleSyncOnWrite:  false,
	}
}

func TestPebbleStateBackend_Basic(t *testing.T) {

	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	stateBackend.Set([]byte("lei"), []byte("goodgood"))

	val := stateBackend.Get([]byte("lei"))
	if val == nil {
		t.Errorf("Key not found")
	}

	if string(val) != "goodgood" {
		t.Errorf("Expected 'goodgood', got %v", val)
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_GetUnexistKey(t *testing.T) {
	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	val := stateBackend.Get([]byte("unexist"))
	if val != nil {
		t.Errorf("Expected nil, got %v", val)
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

// It's ok to set a nil value into pebble
// The return value will be []byte{} with 0 length but not nil
func TestPebbleStateBackend_SetValueNil(t *testing.T) {
	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	// Set value to nil
	stateBackend.Set([]byte("key"), nil)

	// Read the same key
	val := stateBackend.Get([]byte("key"))
	if val == nil {
		t.Errorf("Key not exist. Won't happen!")
	} else if bytes.Equal(val, []byte{}) {
		// Clean up
		testutils.CleanUpDataFolder()
		// Correct!
		return
	} else {
		t.Errorf("Expected []byte{}, got %v", val)
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

// It's ok to set a nil key into pebble
// It will be interpreted as []byte{} with 0 length as key
// So when get the value, use nil or []byte{} as key are equivalent
func TestPebbleStateBackend_SetKeyNil(t *testing.T) {

	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	// Set key to nil
	stateBackend.Set(nil, []byte("value"))

	// Use nil as key to get the value
	val := stateBackend.Get(nil)
	if val == nil {
		t.Errorf("Key not found")
	} else if !bytes.Equal(val, []byte("value")) {
		t.Errorf("Expected 'value', got %v", val)
	}

	// Use []byte{} as key to get the value
	val = stateBackend.Get([]byte{})
	if val == nil {
		t.Errorf("Key not found")
	} else if !bytes.Equal(val, []byte("value")) {
		t.Errorf("Expected 'value', got %v", val)
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_SetMany(t *testing.T) {
	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	keys := [][]byte{[]byte("key1"), []byte("key2"), []byte("key3")}
	values := [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")}

	stateBackend.SetMany(keys, values)

	for i, key := range keys {
		val := stateBackend.Get(key)
		if val == nil {
			t.Errorf("Key not found")
		} else if !bytes.Equal(val, values[i]) {
			t.Errorf("Expected %v, got %v", values[i], val)
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_Delete(t *testing.T) {
	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	keys := [][]byte{[]byte("key1"), []byte("key2"), []byte("key3")}
	values := [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")}

	stateBackend.SetMany(keys, values)

	stateBackend.DeleteMany(keys)

	for _, key := range keys {
		val := stateBackend.Get(key)
		if val != nil {
			t.Errorf("Key not deleted")
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_RangeQuery1(t *testing.T) {

	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	// Keys are strings
	keys := [][]byte{[]byte("key1"), []byte("key2"), []byte("key3")}
	values := [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")}

	stateBackend.SetMany(keys, values)

	resKeys, resValues := stateBackend.RangeQuery([]byte("key"), []byte("key3"))

	if len(resKeys) != 2 {
		t.Errorf("Expected 2 keys, got %v", len(resKeys))
	}

	for i, key := range resKeys {
		if !bytes.Equal(key, keys[i]) {
			t.Errorf("Expected %v, got %v", keys[i], key)
		}

		if !bytes.Equal(resValues[i], values[i]) {
			t.Errorf("Expected %v, got %v", values[i], resValues[i])
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_RangeQuery2(t *testing.T) {

	// We use uint32 to represent the bucket index

	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	// Keys are uint32
	rawKeys := []uint32{1, 0, 8, 2, 3, 9, 7, 8, 4, 5}
	keys := make([][]byte, len(rawKeys))
	for i, key := range rawKeys {
		keys[i] = make([]byte, 4)
		binary.BigEndian.PutUint32(keys[i], key)
	}
	values := [][]byte{
		[]byte("value1"),
		[]byte("value0"),
		[]byte("value8"),
		[]byte("value2"),
		[]byte("value3"),
		[]byte("value9"),
		[]byte("value7"),
		[]byte("value8"),
		[]byte("value4"),
		[]byte("value5"),
	}

	stateBackend.SetMany(keys, values)

	// Range query from 2 to 8
	lower := make([]byte, 4)
	binary.BigEndian.PutUint32(lower, 2)
	upper := make([]byte, 4)
	binary.BigEndian.PutUint32(upper, 8)

	resKeys, resValues := stateBackend.RangeQuery(lower, upper)

	if len(resKeys) != 5 || len(resValues) != 5 {
		t.Errorf("Expected 5 keys, got %v", len(resKeys))
	}

	// The expected order of keys and values with respect to the input values
	expectedIdx := []int{3, 4, 8, 9, 6}

	for i, key := range resKeys {
		if !bytes.Equal(key, keys[expectedIdx[i]]) {
			t.Errorf("Expected %v, got %v", keys[expectedIdx[i]], key)
		}

		if !bytes.Equal(resValues[i], values[expectedIdx[i]]) {
			t.Errorf(
				"Expected %v, got %v",
				values[expectedIdx[i]],
				resValues[i],
			)
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_RangeQueryWithPrefix(t *testing.T) {

	// This test simulates the case where we use the bucketIdx prefix

	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	// Construct keys with the following format:
	// key = bucketIdx + real key
	bucketIdxes := []uint32{1, 2, 3, 1, 2, 3, 1, 2, 3}
	realKeys := [][]byte{
		[]byte("key1"),
		[]byte("key2"),
		[]byte("key3"),
		[]byte("key4"),
		[]byte("key5"),
		[]byte("key6"),
		[]byte("key7"),
		[]byte("key8"),
		[]byte("key9"),
	}

	keys := make([][]byte, len(bucketIdxes))
	for i, idx := range bucketIdxes {
		keySize := raw.SizeUint32(idx) + len(realKeys[i])
		keys[i] = make([]byte, keySize)
		binary.BigEndian.PutUint32(keys[i], idx)
		copy(keys[i][4:], realKeys[i])
	}
	values := [][]byte{
		[]byte("value1"),
		[]byte("value2"),
		[]byte("value3"),
		[]byte("value4"),
		[]byte("value5"),
		[]byte("value6"),
		[]byte("value7"),
		[]byte("value8"),
		[]byte("value9"),
	}

	stateBackend.SetMany(keys, values)

	// Now use range query to get all keys in bucket 2
	lower := make([]byte, 4)
	binary.BigEndian.PutUint32(lower, 2)
	upper := make([]byte, 4)
	binary.BigEndian.PutUint32(upper, 3)

	resKeys, resValues := stateBackend.RangeQuery(lower, upper)

	// We should only pull 3 records
	if len(resKeys) != 3 || len(resValues) != 3 {
		t.Errorf("Expected 3 keys, got %v", len(resKeys))
	}

	// The expected order of keys and values with respect to the input
	// 2-key2, 2-key5, 2-key8
	expectedIdx := []int{1, 4, 7}

	for i, key := range resKeys {

		if !bytes.Equal(key, keys[expectedIdx[i]]) {
			t.Errorf("Expected %v, got %v", keys[expectedIdx[i]], key)
		}

		if !bytes.Equal(resValues[i], values[expectedIdx[i]]) {
			t.Errorf(
				"Expected %v, got %v",
				values[expectedIdx[i]],
				resValues[i],
			)
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}

func TestPebbleStateBackend_MergeMany(t *testing.T) {
	config := createDummyConfig()
	stateBackend := stateBackend.NewPebbleStateBackend(config)

	keys := [][]byte{[]byte("key1"), []byte("key2"), []byte("key3")}
	values := [][]byte{[]byte("value1"), []byte("value2"), []byte("value3")}
	stateBackend.SetMany(keys, values)

	// Now merge the values
	mergedValues := [][]byte{
		[]byte("value1"),
		[]byte("value2"),
		[]byte("value3"),
	}
	stateBackend.MergeMany(keys, mergedValues)

	// Expected values after merging
	for i := range mergedValues {
		mergedValues[i] = append(values[i], mergedValues[i]...)
	}

	// Check the values after merging
	for i, key := range keys {
		value := stateBackend.Get(key)
		if !bytes.Equal(value, mergedValues[i]) {
			t.Errorf("Expected %v, got %v", mergedValues[i], value)
		}
	}

	// Clean up
	testutils.CleanUpDataFolder()
}
