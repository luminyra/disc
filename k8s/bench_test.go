package k8s

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// fullSlice is an EndpointSlice at its default capacity of 100 endpoints.
func fullSlice(name string) string {
	endpoints := make([]string, 100)
	for i := range endpoints {
		endpoints[i] = fmt.Sprintf(`{"addresses":["10.1.%d.%d"],"conditions":{"ready":true,"serving":true,"terminating":false},`+
			`"nodeName":"node-%d","zone":"zone-%d","targetRef":{"kind":"Pod","name":"orders-%d"}}`, i/250, i%250, i%10, i%3, i)
	}
	return `{"metadata":{"name":"` + name + `","resourceVersion":"42"},"addressType":"IPv4",` + ports + `,"endpoints":[` + strings.Join(endpoints, ",") + `]}`
}

// BenchmarkInstances measures building a snapshot after a watch event,
// for a Service with three full slices (300 endpoints).
func BenchmarkInstances(b *testing.B) {
	all := map[string]endpointSlice{}
	for _, name := range []string{"a", "b", "c"} {
		var s endpointSlice
		if err := json.Unmarshal([]byte(fullSlice(name)), &s); err != nil {
			b.Fatal(err)
		}
		all[name] = s
	}
	b.ReportAllocs()
	for b.Loop() {
		instances("orders", "grpc", all)
	}
}

// BenchmarkDecodeEvent measures decoding one MODIFIED event for a full
// slice.
func BenchmarkDecodeEvent(b *testing.B) {
	data := []byte(event("MODIFIED", fullSlice("a")))
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		var ev struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		}
		var s endpointSlice
		if json.Unmarshal(data, &ev) != nil || json.Unmarshal(ev.Object, &s) != nil {
			b.Fatal("decode failed")
		}
	}
}
