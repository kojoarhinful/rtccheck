package probe

import (
	"testing"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

func TestImpairmentDrop(t *testing.T) {
	factory := impairmentFactory{lossPercent: 100}
	impairment, err := factory.NewInterceptor("test")
	if err != nil {
		t.Fatalf("NewInterceptor error: %v", err)
	}
	written := 0
	writer := interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) {
		written++
		return 4, nil
	})
	wrapped := impairment.BindLocalStream(&interceptor.StreamInfo{}, writer)
	n, err := wrapped.Write(&rtp.Header{}, []byte("data"), interceptor.Attributes{})
	if err != nil {
		t.Fatalf("Write error: %v", err)
	}
	if n != 4 {
		t.Fatalf("Write returned %d, want 4", n)
	}
	if written != 0 {
		t.Fatalf("base writer called %d times, want 0", written)
	}
}
