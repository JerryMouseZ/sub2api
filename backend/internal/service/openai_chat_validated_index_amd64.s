#include "textflag.h"

// func chatPlainStringRunAVX2(b []byte) int
// Caller guarantees len(b) >= 32. Overlap the last block for short tails.
TEXT ·chatPlainStringRunAVX2(SB), NOSPLIT, $0-32
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	SUBQ $32, CX
	XORL AX, AX
	MOVL $0x20, DX
	VMOVD DX, X0
	VPBROADCASTB X0, Y0
	MOVL $0x22, DX
	VMOVD DX, X1
	VPBROADCASTB X1, Y1
	MOVL $0x5c, DX
	VMOVD DX, X2
	VPBROADCASTB X2, Y2

loop:
	VMOVDQU (SI)(AX*1), Y3
	// Signed comparison also catches all bytes with the high bit set.
	VPCMPGTB Y3, Y0, Y4
	VPCMPEQB Y3, Y1, Y5
	VPCMPEQB Y3, Y2, Y6
	VPOR Y4, Y5, Y5
	VPOR Y5, Y6, Y6
	VPMOVMSKB Y6, DX
	TESTL DX, DX
	JNE found
	ADDQ $32, AX
	CMPQ AX, CX
	JLE loop
	CMPQ AX, b_len+8(FP)
	JE done
	MOVQ CX, AX
	JMP loop

found:
	BSFL DX, DX
	ADDQ DX, AX
done:
	MOVQ AX, ret+24(FP)
	VZEROUPPER
	RET
