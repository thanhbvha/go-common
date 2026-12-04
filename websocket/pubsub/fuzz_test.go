package pubsub

import (
	"encoding/json"
	"testing"
)

func FuzzCrossNodeMessageDecode(f *testing.F) {
	f.Add([]byte(`{"id":"1","version":1,"type":"notification","node_id":"node"}`))
	f.Add([]byte(`not-json`))
	f.Fuzz(func(t *testing.T, payload []byte) {
		if !json.Valid(payload) {
			return
		}
		var message CrossNodeMessage
		_ = json.Unmarshal(payload, &message)
	})
}
