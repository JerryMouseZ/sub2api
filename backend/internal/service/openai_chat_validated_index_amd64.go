package service

import "golang.org/x/sys/cpu"

func chatPlainStringRun(b []byte) int {
	if len(b) >= 32 && cpu.X86.HasAVX2 {
		return chatPlainStringRunAVX2(b)
	}
	return chatPlainStringRunGeneric(b)
}

//go:noescape
func chatPlainStringRunAVX2(b []byte) int
