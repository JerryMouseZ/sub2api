//go:build !amd64

package service

func chatPlainStringRun(b []byte) int {
	return chatPlainStringRunGeneric(b)
}
