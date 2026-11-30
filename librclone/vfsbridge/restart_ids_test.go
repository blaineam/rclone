package vfsbridge

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// itemIDOf looks name up under dirID and returns the id the server gives it.
func itemIDOf(t *testing.T, s *Server, dirID uint64, name string) uint64 {
	t.Helper()
	resp := s.dispatch(req(t, 1, "lookup", map[string]any{"dirId": dirID, "name": name}))
	if !resp.Ok {
		t.Fatalf("lookup %q: errno %d", name, resp.Error)
	}
	data, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatal(err)
	}
	var info ItemInfo
	if err := json.Unmarshal(data, &info); err != nil {
		t.Fatal(err)
	}
	return info.ID
}

// restart returns a second server over the same remotes, as the next launch of
// the app would, while the filesystem module still holds the first one's ids.
func restart(t *testing.T, first *Server) *Server {
	t.Helper()
	first.Stop()
	second := NewServer()
	for _, name := range []string{"rem_a", "rem_b"} {
		if err := second.AddRemote(name); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(second.Stop)
	return second
}

// An id from before a restart must never act on anything in the new server,
// whatever order the new server meets items in.
func TestIDsFromAnEarlierServerNeverReachAnotherItem(t *testing.T) {
	first, backing, _ := newTestServer(t)
	for _, name := range []string{"keep.txt", "doomed.txt"} {
		if err := os.WriteFile(filepath.Join(backing, name), []byte("content of "+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	oldRemote := itemIDOf(t, first, RootInodeID, "rem_a")
	oldDoomed := itemIDOf(t, first, oldRemote, "doomed.txt")
	oldKeep := itemIDOf(t, first, oldRemote, "keep.txt")

	second := restart(t, first)
	// The same items, met in the other order.
	newRemote := itemIDOf(t, second, RootInodeID, "rem_a")
	newKeep := itemIDOf(t, second, newRemote, "keep.txt")
	newDoomed := itemIDOf(t, second, newRemote, "doomed.txt")
	for _, old := range []uint64{oldRemote, oldDoomed, oldKeep} {
		for _, current := range []uint64{newRemote, newKeep, newDoomed} {
			if old == current {
				t.Errorf("id %d is issued by both servers", old)
			}
		}
	}

	// Every operation that takes an id, using the old ones.
	for _, op := range []struct {
		op   string
		args map[string]any
	}{
		{"remove", map[string]any{"itemId": oldDoomed}},
		{"remove", map[string]any{"itemId": oldKeep}},
		{"write", map[string]any{"itemId": oldDoomed, "offset": 0, "data": []byte("overwritten")}},
		{"setattr", map[string]any{"itemId": oldDoomed, "size": 0}},
		{"getattr", map[string]any{"itemId": oldDoomed}},
		{"open", map[string]any{"itemId": oldDoomed, "write": true}},
		{"read", map[string]any{"itemId": oldDoomed, "offset": 0, "length": 8}},
		{"close", map[string]any{"itemId": oldDoomed}},
		{"reclaim", map[string]any{"itemId": oldDoomed}},
		{"lookup", map[string]any{"dirId": oldRemote, "name": "keep.txt"}},
		{"readdir", map[string]any{"dirId": oldRemote}},
		{"create", map[string]any{"dirId": oldRemote, "name": "stray.txt", "isDir": false}},
		{"rename", map[string]any{"srcDirId": oldRemote, "srcName": "keep.txt", "dstDirId": newRemote, "dstName": "moved.txt"}},
		{"rename", map[string]any{"srcDirId": newRemote, "srcName": "keep.txt", "dstDirId": oldRemote, "dstName": "moved.txt"}},
	} {
		resp := second.dispatch(req(t, 2, op.op, op.args))
		if resp.Ok || resp.Error != cESTALE {
			t.Errorf("%s %v with an earlier server's id: ok=%v errno=%d, want ESTALE", op.op, op.args, resp.Ok, resp.Error)
		}
	}

	for _, name := range []string{"keep.txt", "doomed.txt"} {
		got, err := os.ReadFile(filepath.Join(backing, name))
		if err != nil || string(got) != "content of "+name {
			t.Errorf("%s was changed through an old id: %q, %v", name, got, err)
		}
	}
	for _, name := range []string{"stray.txt", "moved.txt"} {
		if _, err := os.Stat(filepath.Join(backing, name)); err == nil {
			t.Errorf("%s was created through an old id", name)
		}
	}
	// The new ids still work.
	if resp := second.dispatch(req(t, 3, "getattr", map[string]any{"itemId": newKeep})); !resp.Ok {
		t.Errorf("getattr with a current id: errno %d", resp.Error)
	}
}

// Ids stay exact in readers that hold numbers as doubles, never collide with
// the reserved ones, and an unissued id of the current server is merely absent.
func TestIDRange(t *testing.T) {
	s, _, _ := newTestServer(t)
	for range 1000 {
		if e := newEpoch(); e == 0 || e >= 1<<epochBits {
			t.Fatalf("epoch %d", e)
		}
	}
	id := itemIDOf(t, s, RootInodeID, "rem_a")
	if id >= 1<<53 || id <= RootInodeID || s.inodes.Foreign(id) {
		t.Fatalf("issued id %d", id)
	}
	for _, reserved := range []uint64{0, 1, RootInodeID} {
		if s.inodes.Foreign(reserved) {
			t.Errorf("reserved id %d counts as foreign", reserved)
		}
	}
	for _, old := range []uint64{3, 424242, id ^ 1<<32} {
		resp := s.dispatch(req(t, 1, "getattr", map[string]any{"itemId": old}))
		if resp.Ok || resp.Error != cESTALE {
			t.Errorf("foreign id %d: errno %d", old, resp.Error)
		}
	}
	resp := s.dispatch(req(t, 2, "getattr", map[string]any{"itemId": unusedID(s)}))
	if resp.Ok || resp.Error != cENOENT {
		t.Errorf("unissued current id: errno %d", resp.Error)
	}
}
