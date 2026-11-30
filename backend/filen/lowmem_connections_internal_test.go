package filen

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	sdk "github.com/FilenCloudDienste/filen-sdk-go/filen"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each connection left open costs memory the extension doesn't have, so one
// request after another has to travel on the same one.
func TestLowMemRequestsShareAConnection(t *testing.T) {
	var opened atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("chunk"))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	a := &account{Filen: &sdk.Filen{Client: &client.Client{}}, lowMem: true}
	for range 5 {
		response, err := a.lowMemDo(context.Background(), http.MethodGet, server.URL, nil)
		require.NoError(t, err)
		_, err = io.ReadAll(response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
	}
	assert.Equal(t, int32(1), opened.Load(), "connections opened for five requests")
}
