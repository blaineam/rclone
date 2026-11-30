package vfsbridge

// Connection authentication.
//
// The bridge listens on loopback, which every process on the machine can reach,
// and behind it is the decrypted content of every exposed remote. So a
// connection serves nothing until both ends have proved they hold the secret of
// this Server. The host app hands that secret to the filesystem module through
// a channel only the two of them can read (the App Group container).
//
// The handshake is two ordinary request/response frames:
//
//	-> {"id":1,"op":"hello","args":{"nonce":<client nonce>}}
//	<- {"id":1,"ok":true,"result":{"nonce":<server nonce>,"proof":<server proof>}}
//	-> {"id":2,"op":"auth","args":{"proof":<client proof>}}
//	<- {"id":2,"ok":true}
//
// where proof = HMAC-SHA256(secret, label 0x00 port clientNonce serverNonce),
// byte strings travel as base64, and port is two bytes, big endian.
//
//   - The secret never crosses the socket.
//   - The server proves itself first, so a stranger listening on a port the
//     bridge used to own learns nothing from a client and cannot pose as it.
//   - The port is part of both proofs: the client uses the port it dialled and
//     the server the port it accepted on, so a process listening elsewhere
//     cannot relay one end's handshake to the other.
//
// Anything else closes the connection without a reply.

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	secretSize = 32
	nonceSize  = 32

	// maxHandshakeFrame bounds what an unauthenticated peer can make us
	// allocate; both handshake requests are far smaller.
	maxHandshakeFrame = 1024

	serverProofLabel = "es-vfsbridge/1 server"
	clientProofLabel = "es-vfsbridge/1 client"
)

// handshakeTimeout bounds how long an unauthenticated connection may stay open.
// A variable so tests need not wait it out.
var handshakeTimeout = 5 * time.Second

func newSecret() []byte {
	b := make([]byte, secretSize)
	// crypto/rand.Read never returns an error: it crashes the process rather
	// than hand back predictable bytes.
	_, _ = rand.Read(b)
	return b
}

// Secret returns, hex encoded, the secret a client needs to use this server.
// It is new for every Server. Hand it only to the filesystem module, and never
// log it.
func (s *Server) Secret() string {
	return hex.EncodeToString(s.secret)
}

func handshakeProof(secret []byte, label string, port uint16, clientNonce, serverNonce []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(label))
	mac.Write([]byte{0})
	mac.Write(binary.BigEndian.AppendUint16(nil, port))
	mac.Write(clientNonce)
	mac.Write(serverNonce)
	return mac.Sum(nil)
}

type handshakeArgs struct {
	Nonce []byte `json:"nonce,omitempty"`
	Proof []byte `json:"proof,omitempty"`
}

// readHandshake reads one handshake request, which must carry op.
func readHandshake(r io.Reader, op string) (id uint64, args handshakeArgs, err error) {
	var lenBuf [4]byte
	if _, err = io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, args, err
	}
	length := binary.BigEndian.Uint32(lenBuf[:])
	if length == 0 || length > maxHandshakeFrame {
		return 0, args, fmt.Errorf("handshake frame of %d bytes", length)
	}
	data := make([]byte, length)
	if _, err = io.ReadFull(r, data); err != nil {
		return 0, args, err
	}
	var req Request
	if err = json.Unmarshal(data, &req); err != nil {
		return 0, args, fmt.Errorf("handshake request: %w", err)
	}
	if req.Op != op {
		return 0, args, fmt.Errorf("expected %q before anything else", op)
	}
	if err = json.Unmarshal(req.Args, &args); err != nil {
		return 0, args, fmt.Errorf("handshake arguments: %w", err)
	}
	return req.ID, args, nil
}

func writeResponse(w io.Writer, resp *Response) error {
	data, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	return writeLengthPrefixed(w, data)
}

// authenticate runs the handshake on a new connection. A nil return is the
// only thing that lets a connection reach dispatch.
func (s *Server) authenticate(conn net.Conn) error {
	local, ok := conn.LocalAddr().(*net.TCPAddr)
	if !ok || len(s.secret) != secretSize {
		return fmt.Errorf("connection cannot be authenticated")
	}
	port := uint16(local.Port)
	if err := conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return err
	}

	id, hello, err := readHandshake(conn, "hello")
	if err != nil {
		return err
	}
	if len(hello.Nonce) != nonceSize {
		return fmt.Errorf("client nonce of %d bytes", len(hello.Nonce))
	}
	serverNonce := newSecret()[:nonceSize]
	err = writeResponse(conn, okResp(id, handshakeArgs{
		Nonce: serverNonce,
		Proof: handshakeProof(s.secret, serverProofLabel, port, hello.Nonce, serverNonce),
	}))
	if err != nil {
		return err
	}

	id, auth, err := readHandshake(conn, "auth")
	if err != nil {
		return err
	}
	want := handshakeProof(s.secret, clientProofLabel, port, hello.Nonce, serverNonce)
	if !hmac.Equal(auth.Proof, want) {
		return fmt.Errorf("wrong client proof")
	}
	if err := writeResponse(conn, okResp(id, nil)); err != nil {
		return err
	}
	return conn.SetDeadline(time.Time{})
}
