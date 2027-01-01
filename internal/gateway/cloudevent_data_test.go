package gateway

import (
	"encoding/base64"
	"net/http"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// TestStructuredCloudEventData checks data_base64 on every way in that takes a structured
// CloudEvent: the HTTP direct source, JetStream and Kafka.
func TestStructuredCloudEventData(t *testing.T) {
	head := `{"specversion":"1.0","id":"e1","source":"billing","type":"t",`
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	ways := map[string]func(body string) (Event, error){
		"direct": func(body string) (Event, error) { return directEvent(nil, []byte(body), "") },
		"nats": func(body string) (Event, error) {
			return natsEvent(&jetstream.MsgMetadata{}, "s", []byte(body))
		},
		"kafka": func(body string) (Event, error) { return kafkaEvent(&kgo.Record{Topic: "t", Value: []byte(body)}) },
	}
	for way, read := range ways {
		t.Run(way, func(t *testing.T) {
			for name, tt := range map[string]struct {
				fields string
				want   any
			}{
				"JSON bytes are parsed like data":        {`"data_base64":"` + b64(`{"n":1}`) + `"}`, map[string]any{"n": 1.0}},
				"other bytes are a string, as in binary": {`"data_base64":"` + b64("plain text") + `"}`, "plain text"},
				"inline data is as it was":               {`"data":{"n":2}}`, map[string]any{"n": 2.0}},
				"null data with data_base64":             {`"data":null,"data_base64":"` + b64(`{"n":3}`) + `"}`, map[string]any{"n": 3.0}},
				"no data is no data":                     {`"type2":1}`, nil},
			} {
				t.Run(name, func(t *testing.T) {
					ev, err := read(head + tt.fields)
					require.NoError(t, err)
					require.Equal(t, tt.want, ev.Data)
				})
			}
			for name, fields := range map[string]string{
				"both data and data_base64": `"data":{"n":1},"data_base64":"` + b64("x") + `"}`,
				"invalid base64":            `"data_base64":"not base64!"}`,
				"a PNG header":              `"data_base64":"` + b64("\x89PNG\r\n\x1a\n") + `"}`,
				"JSON with a raw latin-1 e": `"data_base64":"` + b64("{\"n\":\"caf\xe9\"}") + `"}`,
			} {
				t.Run(name+" is refused", func(t *testing.T) {
					_, err := read(head + fields)
					var he *httpx.StatusError
					require.ErrorAs(t, err, &he)
					require.Equal(t, http.StatusBadRequest, he.Status)
				})
			}
		})
	}
}
