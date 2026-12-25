package repository

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/lib/pq"
)

// The canonical projection after the generated ID has exactly the same order
// as prepareUsageLogInsert and its type table. A 64-row cohort therefore
// sends 70 bound arrays rather than 4,480 separately parsed SQL parameters.
var walletUsageArrayInsertSQL = func() string {
	casts := make([]string, len(usageLogInsertArgTypes))
	for i, typ := range usageLogInsertArgTypes {
		casts[i] = "$" + strconv.Itoa(i+1) + "::" + typ + "[]"
	}
	return "INSERT INTO usage_logs (" + strings.TrimPrefix(usageLogSelectColumns, "id, ") +
		") SELECT * FROM unnest(" + strings.Join(casts, ",") + ") " +
		"ON CONFLICT (request_id,api_key_id) DO NOTHING RETURNING request_id,api_key_id,id,created_at"
}()

func walletUsageArrayArgs(prepared []usageLogInsertPrepared) ([]any, error) {
	for _, r := range prepared {
		if len(r.args) != len(usageLogInsertArgTypes) {
			return nil, fmt.Errorf("incorrect wallet usage row width %d", len(r.args))
		}
	}
	n := len(prepared)
	col := make([]any, n)
	args := make([]any, len(usageLogInsertArgTypes))
	var (
		ints   pq.Int64Array
		floats pq.Float64Array
		bools  pq.BoolArray
		strs   pq.StringArray
	)
	for i := range args {
		if n > 0 {
			switch prepared[0].args[i].(type) {
			case int64:
				if ints == nil {
					ints = make(pq.Int64Array, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(int64)
					if !ok {
						homogeneous = false
						break
					}
					ints[j] = v
				}
				if homogeneous {
					v, err := ints.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			case int:
				if ints == nil {
					ints = make(pq.Int64Array, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(int)
					if !ok {
						homogeneous = false
						break
					}
					ints[j] = int64(v)
				}
				if homogeneous {
					v, err := ints.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			case int16:
				if ints == nil {
					ints = make(pq.Int64Array, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(int16)
					if !ok {
						homogeneous = false
						break
					}
					ints[j] = int64(v)
				}
				if homogeneous {
					v, err := ints.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			case float64:
				if floats == nil {
					floats = make(pq.Float64Array, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(float64)
					if !ok {
						homogeneous = false
						break
					}
					floats[j] = v
				}
				if homogeneous {
					v, err := floats.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			case bool:
				if bools == nil {
					bools = make(pq.BoolArray, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(bool)
					if !ok {
						homogeneous = false
						break
					}
					bools[j] = v
				}
				if homogeneous {
					v, err := bools.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			case string:
				if strs == nil {
					strs = make(pq.StringArray, n)
				}
				homogeneous := true
				for j := range prepared {
					v, ok := prepared[j].args[i].(string)
					if !ok {
						homogeneous = false
						break
					}
					strs[j] = v
				}
				if homogeneous {
					v, err := strs.Value()
					if err != nil {
						return nil, err
					}
					args[i] = v
					continue
				}
			}
		}
		for j := range prepared {
			col[j] = prepared[j].args[i]
		}
		// Valuer converts nullable numbers, times, JSON and text using the
		// same lib/pq scalar formatting/quoting as the driver. Materialize the
		// value now: col is reused and must not escape into a lazy Array().
		v, err := pq.Array(col).Value()
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return args, nil
}
