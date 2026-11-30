package vfsbridge

import (
	"bytes"
	"crypto/hmac"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func writeTestFrame(c net.Conn, id uint64, op string, args any) error {
	body, err := json.Marshal(map[string]any{"id": id, "op": op, "args": args})
	if err != nil {
		return err
	}
	return writeLengthPrefixed(c, body)
}

type testReply struct {
	ID     uint64        `json:"id"`
	Ok     bool          `json:"ok"`
	Result handshakeArgs `json:"result"`
}

func readTestReply(c net.Conn) (reply testReply, err error) {
	data, err := readLengthPrefixed(c)
	if err != nil {
		return reply, err
	}
	err = json.Unmarshal(data, &reply)
	return reply, err
}

// clientHandshake is the filesystem module's half of the handshake, used by
// every test that talks to a Server over TCP.
func clientHandshake(c net.Conn, secretHex string) error {
	secret, err := hex.DecodeString(secretHex)
	if err != nil {
		return err
	}
	port := uint16(c.RemoteAddr().(*net.TCPAddr).Port)
	clientNonce := newSecret()[:nonceSize]
	if err := writeTestFrame(c, 1, "hello", handshakeArgs{Nonce: clientNonce}); err != nil {
		return err
	}
	hello, err := readTestReply(c)
	if err != nil {
		return err
	}
	want := handshakeProof(secret, serverProofLabel, port, clientNonce, hello.Result.Nonce)
	if !hmac.Equal(hello.Result.Proof, want) {
		return fmt.Errorf("wrong server proof")
	}
	proof := handshakeProof(secret, clientProofLabel, port, clientNonce, hello.Result.Nonce)
	if err := writeTestFrame(c, 2, "auth", handshakeArgs{Proof: proof}); err != nil {
		return err
	}
	auth, err := readTestReply(c)
	if err != nil {
		return err
	}
	if !auth.Ok {
		return fmt.Errorf("authentication refused")
	}
	return nil
}

func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	return c
}

// expectClosed asserts the server hung up without sending anything more.
func expectClosed(t *testing.T, c net.Conn) {
	t.Helper()
	got, err := io.ReadAll(c)
	if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("server kept an unauthenticated connection open")
	}
	if len(got) != 0 {
		t.Fatalf("server answered an unauthenticated peer: %q", got)
	}
}

// No operation is served before the handshake, whether it is sent first or
// after only the hello.
func TestUnauthenticatedOperationsAreRefused(t *testing.T) {
	_, addr := startBridge(t)
	for _, op := range []string{
		"activate", "getattr", "readdir", "lookup", "open", "read", "write",
		"create", "remove", "rename", "setattr", "statfs", "deactivate",
		"uploadqueue", "rescue", "debugGoroutines", "auth",
	} {
		c := dialRaw(t, addr)
		if err := writeTestFrame(c, 1, op, map[string]any{"itemId": 2, "dirId": 2}); err != nil {
			t.Fatal(err)
		}
		expectClosed(t, c)
	}

	c := dialRaw(t, addr)
	if err := writeTestFrame(c, 1, "hello", handshakeArgs{Nonce: make([]byte, nonceSize)}); err != nil {
		t.Fatal(err)
	}
	if _, err := readTestReply(c); err != nil {
		t.Fatal(err)
	}
	if err := writeTestFrame(c, 2, "readdir", map[string]any{"dirId": 2}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, c)
}

func TestWrongSecretIsRefused(t *testing.T) {
	s, addr := startBridge(t)
	other := NewServer()
	if other.Secret() == s.Secret() {
		t.Fatal("two servers share a secret")
	}
	if b, err := hex.DecodeString(s.Secret()); err != nil || len(b) != secretSize {
		t.Fatalf("secret is not %d hex bytes", secretSize)
	}
	// A well-behaved client stops at the server's proof...
	if err := clientHandshake(dialRaw(t, addr), other.Secret()); err == nil {
		t.Fatal("handshake with the wrong secret succeeded")
	}
	// ...and one that ignores it and sends its own proof is still refused.
	c := dialRaw(t, addr)
	nonce := make([]byte, nonceSize)
	if err := writeTestFrame(c, 1, "hello", handshakeArgs{Nonce: nonce}); err != nil {
		t.Fatal(err)
	}
	hello, err := readTestReply(c)
	if err != nil {
		t.Fatal(err)
	}
	port := uint16(c.RemoteAddr().(*net.TCPAddr).Port)
	proof := handshakeProof(other.secret, clientProofLabel, port, nonce, hello.Result.Nonce)
	if err := writeTestFrame(c, 2, "auth", handshakeArgs{Proof: proof}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, c)
}

// Neither a replayed proof, the server's own proof reflected back, nor a proof
// made for another port opens a connection.
func TestReplayedReflectedAndRelayedProofsAreRefused(t *testing.T) {
	s, addr := startBridge(t)
	nonce := bytes.Repeat([]byte{7}, nonceSize)
	var earlier []byte
	for _, attempt := range []string{"record", "replay", "reflect", "relay"} {
		c := dialRaw(t, addr)
		if err := writeTestFrame(c, 1, "hello", handshakeArgs{Nonce: nonce}); err != nil {
			t.Fatal(err)
		}
		hello, err := readTestReply(c)
		if err != nil {
			t.Fatal(err)
		}
		port := uint16(c.RemoteAddr().(*net.TCPAddr).Port)
		var proof []byte
		switch attempt {
		case "record":
			earlier = handshakeProof(s.secret, clientProofLabel, port, nonce, hello.Result.Nonce)
			continue
		case "replay":
			proof = earlier
		case "reflect":
			proof = hello.Result.Proof
		case "relay":
			proof = handshakeProof(s.secret, clientProofLabel, port+1, nonce, hello.Result.Nonce)
		}
		if err := writeTestFrame(c, 2, "auth", handshakeArgs{Proof: proof}); err != nil {
			t.Fatal(err)
		}
		expectClosed(t, c)
	}
}

func TestHandshakeBounds(t *testing.T) {
	_, addr := startBridge(t)

	// A large frame is refused on its length alone.
	c := dialRaw(t, addr)
	if _, err := c.Write(binary.BigEndian.AppendUint32(nil, maxHandshakeFrame+1)); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, c)

	for _, n := range []int{0, nonceSize - 1, nonceSize + 1} {
		c = dialRaw(t, addr)
		if err := writeTestFrame(c, 1, "hello", handshakeArgs{Nonce: make([]byte, n)}); err != nil {
			t.Fatal(err)
		}
		expectClosed(t, c)
	}
}

// A peer that says nothing is dropped; one that authenticated may idle.
func TestHandshakeDeadline(t *testing.T) {
	old := handshakeTimeout
	handshakeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { handshakeTimeout = old })
	s, addr := startBridge(t)

	expectClosed(t, dialRaw(t, addr))

	c := dialRaw(t, addr)
	if err := clientHandshake(c, s.Secret()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * handshakeTimeout)
	if err := writeTestFrame(c, 3, "getattr", map[string]any{"itemId": 2}); err != nil {
		t.Fatal(err)
	}
	if reply, err := readTestReply(c); err != nil || reply.ID != 3 {
		t.Fatalf("idle authenticated connection was dropped: %v %+v", err, reply)
	}
}

// Pins the proof's byte layout against an independently computed value, so the
// Swift client (BridgeClientTests pins the same vector) cannot drift from it.
func TestHandshakeProofVector(t *testing.T) {
	secret := bytes.Repeat([]byte{0x11}, secretSize)
	got := handshakeProof(secret, serverProofLabel, 0x1234,
		bytes.Repeat([]byte{0x22}, nonceSize), bytes.Repeat([]byte{0x33}, nonceSize))
	const want = "a94f846da7b6a26a895829a719017ea6a796c2ef3bd1aa91f4ad42aa8c314866"
	if hex.EncodeToString(got) != want {
		t.Fatalf("proof = %x", got)
	}
}
