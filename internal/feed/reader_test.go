package feed

import (
	"bytes"
	"strings"
	"testing"
)

func TestReadFrameDoesNotRetainOversizedBufferOrAliasQueuedFrame(t *testing.T) {
	var buffer bytes.Buffer
	raw := `{"event":"price","symbol":"EUR/USD","timestamp":1797079200,"price":1.1}`
	first, ok, err := readFrame(&buffer, strings.NewReader(raw), true)
	if err != nil || !ok || buffer.Cap() == 0 {
		t.Fatalf("first frame: %+v %v %v", first, ok, err)
	}
	second, ok, err := readFrame(&buffer, strings.NewReader(strings.Replace(raw, "EUR/USD", "BTC/USD", 1)), true)
	if err != nil || !ok || second.Symbol != "BTC/USD" || first.Symbol != "EUR/USD" || first.Price == nil || *first.Price != 1.1 {
		t.Fatalf("queued frame was overwritten: first=%+v second=%+v %v %v", first, second, ok, err)
	}
	large := `{"event":"heartbeat","padding":"` + strings.Repeat("x", maxRetainedBuffer) + `"}`
	if frame, ok, err := readFrame(&buffer, strings.NewReader(large), true); err != nil || !ok || frame.Event != "heartbeat" || buffer.Cap() != 0 {
		t.Fatalf("large frame retained %d buffer bytes: %+v %v %v", buffer.Cap(), frame, ok, err)
	}
}
