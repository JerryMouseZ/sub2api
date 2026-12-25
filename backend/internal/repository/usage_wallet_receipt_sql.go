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
	col := make([]any, len(prepared))
	args := make([]any, len(usageLogInsertArgTypes))
	for i := range args {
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
