package sddl

import (
	"bytes"
	"testing"
)

func header() []byte {
	b := make([]byte, minHeader)
	b[0] = 1
	return b
}

func TestRoundTripKeepsTheBytes(t *testing.T) {
	in := append(header(), 1, 2, 3, 4)
	sd, err := FromBinary(in)
	if err != nil {
		t.Fatal(err)
	}
	in[len(in)-1] = 9 // the caller reuses its buffer
	out := sd.Binary()
	if !bytes.Equal(out, append(header(), 1, 2, 3, 4)) {
		t.Fatalf("bytes changed: %v", out)
	}
	out[0] = 7 // and the result is a copy
	if sd.Binary()[0] != 1 {
		t.Fatal("Binary returned the internal slice")
	}
}

func TestRejectsShortAndWrongRevision(t *testing.T) {
	if _, err := FromBinary(make([]byte, minHeader-1)); err == nil {
		t.Fatal("short input accepted")
	}
	bad := header()
	bad[0] = 2
	if _, err := FromBinary(bad); err == nil {
		t.Fatal("wrong revision accepted")
	}
	var nilSD *SecurityDescriptor
	if nilSD.Binary() != nil {
		t.Fatal("nil descriptor should have no bytes")
	}
}
