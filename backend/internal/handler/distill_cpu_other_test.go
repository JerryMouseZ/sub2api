//go:build unit && !linux

package handler

import "testing"

func distillCPUSeconds(t *testing.T) float64 {
	t.Skip("process CPU timing is only available in the Linux replay fixture")
	return 0
}
