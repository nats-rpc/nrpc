package nrpc_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/nats-rpc/nrpc"
)

//go:generate protoc --go_out=. --go_opt=paths=source_relative nrpc_test.proto
//go:generate mv nrpc_test.pb.go nrpcpb_test.go

func TestBasic(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
		if err := nrpc.Publish(&DummyMessage{Foobar: "world"}, nil, nc, m.Reply, "protobuf"); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer subn.Unsubscribe()

	var dm DummyMessage
	if err := nrpc.Call(
		&DummyMessage{Foobar: "hello"}, &dm, nc, "foo.bar", "protobuf", 5*time.Second,
	); err != nil {
		t.Fatal(err)
	}
	if dm.Foobar != "world" {
		t.Fatal("wrong response: ", string(dm.Foobar))
	}
}

func TestDecode(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	var name string
	subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
		rname := strings.Split(m.Subject, ".")[1]
		var dm DummyMessage
		if rname != name {
			t.Fatal("unexpected name: " + rname)
		} else if err := proto.Unmarshal(m.Data, &dm); err != nil {
			t.Fatal(err)
		} else if dm.Foobar != "hello" {
			t.Fatal("unexpected inner request: " + dm.Foobar)
		} else if err := nrpc.Publish(&DummyMessage{Foobar: "world"}, nil, nc, m.Reply, "protobuf"); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer subn.Unsubscribe()

	var names = []string{"lorem", "ipsum", "dolor"}
	for _, n := range names {
		name = n
		var dm DummyMessage
		if err := nrpc.Call(
			&DummyMessage{Foobar: "hello"}, &dm, nc, "foo."+name, "protobuf", 5*time.Second,
		); err != nil {
			t.Fatal(err)
		}
		if dm.Foobar != "world" {
			t.Fatal("wrong response: ", string(dm.Foobar))
		}
	}
}

func TestStreamCall(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	t.Run("Simple stream", func(t *testing.T) {
		subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
			time.Sleep(60 * time.Millisecond)
			// Send an empty message
			if err := nc.Publish(m.Reply, []byte{0}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(60 * time.Millisecond)
			// Send a first message
			if err := nrpc.Publish(
				&DummyMessage{Foobar: "hello"},
				nil,
				nc, m.Reply, "protobuf",
			); err != nil {
				t.Fatal(err)
			}
			time.Sleep(60 * time.Millisecond)
			log.Print("Sending 'world'")
			// Send a second message
			if err := nrpc.Publish(
				&DummyMessage{Foobar: "world"},
				nil,
				nc, m.Reply, "protobuf",
			); err != nil {
				t.Fatal(err)
			}
			log.Print("Sending EOF")
			// Send the EOS marker
			if err := nrpc.Publish(
				nil,
				&nrpc.Error{Type: nrpc.Error_EOS, MsgCount: 2},
				nc, m.Reply, "protobuf",
			); err != nil {
				t.Fatal(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		sub, err := nrpc.StreamCall(
			context.TODO(), nc, "foo.*", &DummyMessage{}, "protobuf", 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}

		var dm DummyMessage
		var cont bool

		err = sub.Next(&dm)
		if err != nil {
			t.Fatal(err)
		}

		err = sub.Next(&dm)
		if err != nil {
			t.Fatal(err)
		}

		err = sub.Next(&dm)
		if err != nrpc.ErrEOS {
			t.Fatalf("Expected EOS, got %s", err)
		}
		if cont {
			t.Errorf("Expects cont=false")
		}
		err = sub.Next(&dm)
		if err != nats.ErrBadSubscription {
			t.Errorf("Expected a ErrBadSubscription, got %s", err)
		}
	})

	t.Run("Error", func(t *testing.T) {
		subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
			if err := nrpc.Publish(
				nil,
				&nrpc.Error{Type: nrpc.Error_CLIENT, Message: "error"},
				nc, m.Reply, "protobuf",
			); err != nil {
				t.Fatal(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		sub, err := nrpc.StreamCall(
			context.TODO(), nc, "foo.*", &DummyMessage{}, "protobuf", 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}

		err = sub.Next(&DummyMessage{})
		if err == nil {
			t.Fatalf("Expected an error, got %s", err)
		}
		if nErr, ok := err.(*nrpc.Error); ok {
			if nErr.Message != "error" {
				t.Errorf("Expected message='error', got %s", nErr.Message)
			}
		} else {
			t.Errorf("Expected a nrpc.Error, got %s", err)
		}
		err = sub.Next(&DummyMessage{})
		if err != nats.ErrBadSubscription {
			t.Errorf("Expected a ErrBadSubscription, got %s", err)
		}
	})
}

func TestError(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
		if err := nrpc.Publish(
			&DummyMessage{Foobar: "world"},
			&nrpc.Error{Type: nrpc.Error_CLIENT, Message: "anerror"},
			nc, m.Reply, "protobuf",
		); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer subn.Unsubscribe()

	err = nrpc.Call(&DummyMessage{Foobar: "hello"}, &DummyMessage{}, nc, "foo.bar", "protobuf", 5*time.Second)
	if err == nil {
		t.Fatal("error expected")
	}
	if err.Error() != "CLIENT error: anerror" {
		t.Fatal("wrong error: ", err.Error())
	}
}

func TestTimeout(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	subn, err := nc.Subscribe("foo.*", func(m *nats.Msg) {
		time.Sleep(time.Second)
		// The client has timed out and the connection may be closed by now:
		// this handler runs in its own goroutine, possibly after the test has
		// completed, so it must not call t.Fatal. Ignore the publish error.
		_ = nrpc.Publish(&DummyMessage{Foobar: "world"}, nil, nc, m.Reply, "protobuf")
	})
	if err != nil {
		t.Fatal(err)
	}
	defer subn.Unsubscribe()

	err = nrpc.Call(&DummyMessage{Foobar: "hello"}, &DummyMessage{}, nc, "foo.bar", "protobuf", 500*time.Millisecond)
	if err == nil {
		t.Fatal("error expected")
	} else if err.Error() != "nats: timeout" {
		t.Fatal("unexpected error: " + err.Error())
	}
}

func TestCallNoResponders(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	// No subscriber listens on this subject: NATS replies with an empty
	// payload and a 'Status: 503' header. This must surface as
	// nats.ErrNoResponders, not as a successful empty reply.
	for _, encoding := range []string{"protobuf", "json"} {
		t.Run(encoding, func(t *testing.T) {
			var dm DummyMessage
			err := nrpc.Call(
				&DummyMessage{Foobar: "hello"}, &dm, nc,
				"nrpc.test.noresponders", encoding, 5*time.Second,
			)
			if err != nats.ErrNoResponders {
				t.Fatalf("Expected ErrNoResponders, got %v", err)
			}
		})
	}
}

func TestPollNoResponders(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	// Poll builds the request/reply exchange manually (PublishRequest +
	// ChanSubscribe), so nats.go does not intercept the 'Status: 503'
	// no-responders message. It must surface as nats.ErrNoResponders.
	for _, encoding := range []string{"protobuf", "json"} {
		t.Run(encoding, func(t *testing.T) {
			var dm DummyMessage
			err := nrpc.Poll(
				&DummyMessage{Foobar: "hello"}, &dm, nc,
				"nrpc.test.noresponders", encoding, 5*time.Second,
				1, func() error { return nil },
			)
			if err != nats.ErrNoResponders {
				t.Fatalf("Expected ErrNoResponders, got %v", err)
			}
		})
	}
}

func TestTimeoutHeaderSent(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	t.Run("Call", func(t *testing.T) {
		gotHeader := make(chan string, 1)
		subn, err := nc.Subscribe("foo.timeout.call", func(m *nats.Msg) {
			gotHeader <- m.Header.Get(nrpc.TimeoutHeader)
			if err := nrpc.Publish(&DummyMessage{Foobar: "world"}, nil, nc, m.Reply, "protobuf"); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		var dm DummyMessage
		if err := nrpc.Call(
			&DummyMessage{Foobar: "hello"}, &dm, nc,
			"foo.timeout.call", "protobuf", 1500*time.Millisecond,
		); err != nil {
			t.Fatal(err)
		}
		if h := <-gotHeader; h != "1500" {
			t.Errorf("Expected NRPC-Timeout=1500, got %q", h)
		}
	})

	t.Run("NoReply", func(t *testing.T) {
		gotHeader := make(chan string, 1)
		subn, err := nc.Subscribe("foo.timeout.noreply", func(m *nats.Msg) {
			gotHeader <- m.Header.Get(nrpc.TimeoutHeader)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		if err := nrpc.Call(
			&DummyMessage{Foobar: "hello"}, &nrpc.NoReply{}, nc,
			"foo.timeout.noreply", "protobuf", 5*time.Second,
		); err != nil {
			t.Fatal(err)
		}
		if h := <-gotHeader; h != "5000" {
			t.Errorf("Expected NRPC-Timeout=5000, got %q", h)
		}
	})

	t.Run("Poll", func(t *testing.T) {
		gotHeader := make(chan string, 1)
		subn, err := nc.Subscribe("foo.timeout.poll", func(m *nats.Msg) {
			gotHeader <- m.Header.Get(nrpc.TimeoutHeader)
			if err := nrpc.Publish(&DummyMessage{Foobar: "world"}, nil, nc, m.Reply, "protobuf"); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		var dm DummyMessage
		if err := nrpc.Poll(
			&DummyMessage{Foobar: "hello"}, &dm, nc,
			"foo.timeout.poll", "protobuf", 5*time.Second,
			1, func() error { return nil },
		); err != nil {
			t.Fatal(err)
		}
		if h := <-gotHeader; h != "5000" {
			t.Errorf("Expected NRPC-Timeout=5000, got %q", h)
		}
	})

	t.Run("StreamCall", func(t *testing.T) {
		gotHeader := make(chan string, 1)
		subn, err := nc.Subscribe("foo.timeout.stream", func(m *nats.Msg) {
			gotHeader <- m.Header.Get(nrpc.TimeoutHeader)
			if err := nrpc.Publish(
				nil, &nrpc.Error{Type: nrpc.Error_EOS, MsgCount: 0},
				nc, m.Reply, "protobuf",
			); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer subn.Unsubscribe()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sub, err := nrpc.StreamCall(
			ctx, nc, "foo.timeout.stream", &DummyMessage{}, "protobuf", 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var dm DummyMessage
		if err := sub.Next(&dm); err != nrpc.ErrEOS {
			t.Fatalf("Expected EOS, got %v", err)
		}
		if h := <-gotHeader; h != "5000" {
			t.Errorf("Expected NRPC-Timeout=5000, got %q", h)
		}
	})
}

func TestServerClientTimeout(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	newRequest := func(replySubject string, handler func(context.Context) (proto.Message, error)) *nrpc.Request {
		r := nrpc.NewRequest(context.Background(), nc, "test.subject", replySubject)
		r.Encoding = "protobuf"
		r.MethodName = "testMethod"
		r.Handler = handler
		return r
	}
	subscribeReply := func(t *testing.T, subject string) chan *nats.Msg {
		ch := make(chan *nats.Msg, 10)
		sub, err := nc.ChanSubscribe(subject, ch)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sub.Unsubscribe() })
		return ch
	}
	expectNoReply := func(t *testing.T, ch chan *nats.Msg, wait time.Duration) {
		t.Helper()
		select {
		case m := <-ch:
			t.Fatalf("Expected no reply, got %v", m.Data)
		case <-time.After(wait):
		}
	}
	expectReply := func(t *testing.T, ch chan *nats.Msg) DummyMessage {
		t.Helper()
		select {
		case m := <-ch:
			var dm DummyMessage
			if err := nrpc.Unmarshal("protobuf", m.Data, &dm); err != nil {
				t.Fatal(err)
			}
			return dm
		case <-time.After(2 * time.Second):
			t.Fatal("Expected a reply, got nothing")
			return DummyMessage{}
		}
	}
	expectErrorReply := func(t *testing.T, ch chan *nats.Msg) *nrpc.Error {
		t.Helper()
		select {
		case m := <-ch:
			var dm DummyMessage
			err := nrpc.UnmarshalResponse("protobuf", m.Data, &dm)
			nrpcErr, ok := err.(*nrpc.Error)
			if !ok {
				t.Fatalf("Expected a nrpc.Error reply, got %v", err)
			}
			return nrpcErr
		case <-time.After(2 * time.Second):
			t.Fatal("Expected an error reply, got nothing")
			return nil
		}
	}
	okHandler := func(ctx context.Context) (proto.Message, error) {
		return &DummyMessage{Foobar: "world"}, nil
	}

	t.Run("ReplyWithinTimeout", func(t *testing.T) {
		ch := subscribeReply(t, "reply.within")
		r := newRequest("reply.within", okHandler)
		h := nats.Header{}
		h.Set(nrpc.TimeoutHeader, "5000")
		r.ApplyClientTimeout(h)
		r.RunAndReply()
		if dm := expectReply(t, ch); dm.Foobar != "world" {
			t.Errorf("Wrong response: %q", dm.Foobar)
		}
	})

	t.Run("NoHeaderDefaultDeadline", func(t *testing.T) {
		ch := subscribeReply(t, "reply.noheader")
		r := newRequest("reply.noheader", func(ctx context.Context) (proto.Message, error) {
			time.Sleep(150 * time.Millisecond)
			return &DummyMessage{Foobar: "world"}, nil
		})
		r.ApplyClientTimeout(nil)
		r.RunAndReply()
		// The default deadline (5s) is well above 150ms: the reply is sent.
		if dm := expectReply(t, ch); dm.Foobar != "world" {
			t.Errorf("Wrong response: %q", dm.Foobar)
		}
	})

	t.Run("DefaultDeadlineApplies", func(t *testing.T) {
		// An absent header means the server assumes DefaultClientTimeout.
		oldDefault := nrpc.DefaultClientTimeout
		nrpc.DefaultClientTimeout = 100 * time.Millisecond
		defer func() { nrpc.DefaultClientTimeout = oldDefault }()

		ch := subscribeReply(t, "reply.default")
		r := newRequest("reply.default", func(ctx context.Context) (proto.Message, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		r.ApplyClientTimeout(nil)
		r.RunAndReply()
		if nrpcErr := expectErrorReply(t, ch); nrpcErr.Type != nrpc.Error_SERVERTIMEOUT {
			t.Errorf("Expected SERVERTIMEOUT, got %s", nrpcErr.Type)
		}
	})

	t.Run("InvalidHeaderUsesDefault", func(t *testing.T) {
		ch := subscribeReply(t, "reply.invalid")
		r := newRequest("reply.invalid", okHandler)
		h := nats.Header{}
		h.Set(nrpc.TimeoutHeader, "abc")
		r.ApplyClientTimeout(h)
		r.RunAndReply()
		if dm := expectReply(t, ch); dm.Foobar != "world" {
			t.Errorf("Wrong response: %q", dm.Foobar)
		}
	})

	t.Run("ExpiredBeforeRun", func(t *testing.T) {
		ch := subscribeReply(t, "reply.expired")
		handlerRan := false
		r := newRequest("reply.expired", func(ctx context.Context) (proto.Message, error) {
			handlerRan = true
			return &DummyMessage{Foobar: "world"}, nil
		})
		h := nats.Header{}
		h.Set(nrpc.TimeoutHeader, "50")
		r.ApplyClientTimeout(h)
		// Simulate time spent queueing before the handler runs.
		time.Sleep(100 * time.Millisecond)
		r.RunAndReply()
		if handlerRan {
			t.Error("Handler should not have run after the client timeout")
		}
		expectNoReply(t, ch, 200*time.Millisecond)
	})

	t.Run("HandlerCanceledAtDeadline", func(t *testing.T) {
		ch := subscribeReply(t, "reply.canceled")
		r := newRequest("reply.canceled", func(ctx context.Context) (proto.Message, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		h := nats.Header{}
		h.Set(nrpc.TimeoutHeader, "100")
		r.ApplyClientTimeout(h)
		start := time.Now()
		r.RunAndReply()
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("Handler was not canceled at the deadline, took %s", elapsed)
		}
		// The normal reply is suppressed, but a SERVERTIMEOUT error is sent.
		if nrpcErr := expectErrorReply(t, ch); nrpcErr.Type != nrpc.Error_SERVERTIMEOUT {
			t.Errorf("Expected SERVERTIMEOUT, got %s", nrpcErr.Type)
		}
	})

	t.Run("SlowHandlerReplyDropped", func(t *testing.T) {
		ch := subscribeReply(t, "reply.slow")
		r := newRequest("reply.slow", func(ctx context.Context) (proto.Message, error) {
			time.Sleep(300 * time.Millisecond)
			return &DummyMessage{Foobar: "world"}, nil
		})
		h := nats.Header{}
		h.Set(nrpc.TimeoutHeader, "100")
		r.ApplyClientTimeout(h)
		r.RunAndReply()
		expectNoReply(t, ch, 200*time.Millisecond)
	})
}

func TestCallServerTimeout(t *testing.T) {
	nc, err := nats.Connect(nrpc.NatsURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	newServer := func(t *testing.T, subject string, handler func(context.Context) (proto.Message, error)) {
		subn, err := nc.Subscribe(subject, func(m *nats.Msg) {
			r := nrpc.NewRequest(context.Background(), nc, m.Subject, m.Reply)
			r.Encoding = "protobuf"
			r.MethodName = "testMethod"
			r.ApplyClientTimeout(m.Header)
			r.Handler = handler
			r.RunAndReply()
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { subn.Unsubscribe() })
	}

	t.Run("ReceivesServerTimeoutWithinGrace", func(t *testing.T) {
		newServer(t, "foo.grace.hit", func(ctx context.Context) (proto.Message, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		var dm DummyMessage
		err := nrpc.Call(
			&DummyMessage{Foobar: "hello"}, &dm, nc,
			"foo.grace.hit", "protobuf", 100*time.Millisecond,
		)
		nrpcErr, ok := err.(*nrpc.Error)
		if !ok {
			t.Fatalf("Expected a nrpc.Error, got %v", err)
		}
		if nrpcErr.Type != nrpc.Error_SERVERTIMEOUT {
			t.Errorf("Expected SERVERTIMEOUT, got %s", nrpcErr.Type)
		}
	})

	t.Run("GraceDoesNotWaitIndefinitely", func(t *testing.T) {
		// The handler ignores its context and answers after 500ms, beyond
		// timeout (100ms) + grace (200ms): the client must give up with a
		// plain nats timeout, around 300ms.
		newServer(t, "foo.grace.miss", func(ctx context.Context) (proto.Message, error) {
			time.Sleep(500 * time.Millisecond)
			return &DummyMessage{Foobar: "world"}, nil
		})
		start := time.Now()
		var dm DummyMessage
		err := nrpc.Call(
			&DummyMessage{Foobar: "hello"}, &dm, nc,
			"foo.grace.miss", "protobuf", 100*time.Millisecond,
		)
		if err == nil || err.Error() != "nats: timeout" {
			t.Fatalf("Expected nats timeout, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 450*time.Millisecond {
			t.Errorf("Call took %s, expected ~timeout+grace (300ms)", elapsed)
		}
	})
}

var (
	encodingTestMsg = DummyMessage{Foobar: "hello"}
	encodingTests   = []struct {
		encoding string
		data     []byte
	}{
		{"protobuf", []byte{10, 5, 104, 101, 108, 108, 111}},
		{"json", []byte(`{"foobar":"hello"}`)},
	}
)

func TestMarshal(t *testing.T) {
	for _, tt := range encodingTests {
		t.Run("Marshal"+tt.encoding, func(t *testing.T) {
			b, err := nrpc.Marshal(tt.encoding, &encodingTestMsg)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(b, tt.data) {
				t.Errorf("Marshal %s failed", tt.encoding)
			}
		})
	}
}

func TestUnmarshal(t *testing.T) {
	for _, tt := range encodingTests {
		t.Run("Unmarshal"+tt.encoding, func(t *testing.T) {
			var msg DummyMessage
			err := nrpc.Unmarshal(tt.encoding, tt.data, &msg)
			if err != nil {
				t.Fatal(err)
			}
			if msg.Foobar != encodingTestMsg.Foobar {
				t.Errorf(
					"%s decode failed. Expected %#v, got %#v",
					tt.encoding, encodingTestMsg, msg)
			}
		})
	}
}

func TestMarshalUnmarshalResponse(t *testing.T) {
	for _, tt := range encodingTests {
		t.Run("UnmarshalResponse"+tt.encoding, func(t *testing.T) {
			var msg DummyMessage
			err := nrpc.UnmarshalResponse(tt.encoding, tt.data, &msg)
			if err != nil {
				t.Fatal(err)
			}
			if msg.Foobar != encodingTestMsg.Foobar {
				t.Errorf(
					"%s decode failed. Expected %#v, got %#v",
					tt.encoding, encodingTestMsg, msg)
			}
		})
		t.Run("MarshalErrorResponse"+tt.encoding, func(t *testing.T) {
			data, err := nrpc.MarshalErrorResponse(tt.encoding, &nrpc.Error{
				Type: nrpc.Error_SERVER, Message: "Some error",
			})
			if err != nil {
				t.Fatal("Unexpected error:", err)
			}
			switch tt.encoding {
			case "protobuf":
				if data[0] != 0 {
					t.Error("Expects payload to start with a '0', got", data[0])
				}
			case "json":
				var expected = `{"__error__":{"type":"SERVER","message":"Some error"}}`
				if string(data) != expected {
					t.Errorf("Invalid json-encoded error. Expects %s, got %s", expected, string(data))
				}
			}
			var msg DummyMessage
			err = nrpc.UnmarshalResponse(tt.encoding, data, &msg)
			if err == nil {
				t.Errorf("Expected an error, got nil")
				return
			}
			repErr, ok := err.(*nrpc.Error)
			if !ok {
				t.Errorf("Expected a nrpc.Error, got %#v", err)
				return
			}
			if repErr.Type != nrpc.Error_SERVER || repErr.Message != "Some error" {
				t.Errorf("Unexpected err: %#v", *repErr)
			}
		})
	}
}

// MSG Greeter.SayHello-json 1 _INBOX.test 16\r\n{"foobar":"hello"}\r\n

func compareStringSlices(t *testing.T, expected, actual []string) {
	if len(expected) != len(expected) {
		t.Errorf("String slices are different. Expected [%s], got [%s]",
			strings.Join(expected, ","), strings.Join(actual, ","))
		return
	}
	for i, expectedValue := range expected {
		if actual[i] != expectedValue {
			t.Errorf("String slices are different. Expected [%s], got [%s]",
				strings.Join(expected, ","), strings.Join(actual, ","))
			return
		}
	}
}

func TestParseSubject(t *testing.T) {
	for i, tt := range []struct {
		pkgSubject     string
		pkgParamsCount int
		svcSubject     string
		svcParamsCount int
		mtParamsCount  int
		subject        string
		pkgParams      []string
		svcParams      []string
		mtParams       []string
		name           string
		encoding       string
		err            string
	}{
		{"", 0, "foo", 0, 0, "foo.bar", nil, nil, nil, "bar", "protobuf", ""},
		{"", 0, "foo", 0, 0, "foo.bar.protobuf", nil, nil, nil, "bar", "protobuf", ""},
		{"", 0, "foo", 0, 0, "foo.bar.json", nil, nil, nil, "bar", "json", ""},
		{"", 0, "foo", 0, 0, "foo.bar.json.protobuf", nil, nil, nil, "bar", "",
			"Invalid subject tail length. Expects 0 or 1 parts, got 2"},
		{"demo", 0, "foo", 0, 0, "demo.foo.bar", nil, nil, nil, "bar", "protobuf", ""},
		{"demo", 0, "foo", 0, 0, "demo.foo.bar.json", nil, nil, nil, "bar", "json", ""},
		{"demo", 0, "foo", 0, 0, "foo.bar.json", nil, nil, nil, "", "",
			"Invalid subject prefix. Expected 'demo', got 'foo'"},
		{"demo", 2, "foo", 0, 0, "demo.p1.p2.foo.bar.json", []string{"p1", "p2"}, nil, nil, "bar", "json", ""},
		{"demo", 2, "foo", 1, 0, "demo.p1.p2.foo.sp1.bar.json", []string{"p1", "p2"}, []string{"sp1"}, nil, "bar", "json", ""},
		{"demo.pkg", 1, "nested.svc", 1, 0, "demo.pkg.p1.nested.svc.sp1.bar",
			[]string{"p1"}, []string{"sp1"}, nil, "bar", "protobuf", ""},
	} {
		pkgParams, svcParams, name, tail, err := nrpc.ParseSubject(
			tt.pkgSubject, tt.pkgParamsCount,
			tt.svcSubject, tt.svcParamsCount,
			tt.subject)
		var mtParams []string
		var encoding string
		if err == nil {
			mtParams, encoding, err = nrpc.ParseSubjectTail(tt.mtParamsCount, tail)
		}
		compareStringSlices(t, tt.pkgParams, pkgParams)
		compareStringSlices(t, tt.svcParams, svcParams)
		compareStringSlices(t, tt.mtParams, mtParams)
		if name != tt.name {
			t.Errorf("test %d: Expected name=%s, got %s", i, tt.name, name)
		}
		if encoding != tt.encoding {
			t.Errorf("text %d: Expected encoding=%s, got %s", i, tt.encoding, encoding)
		}
		if tt.err == "" && err != nil {
			t.Errorf("text %d: Unexpected error %s", i, err)
		} else if tt.err != "" && err == nil {
			t.Errorf("text %d: Expected error, got nothing", i)
		} else if tt.err != "" && tt.err != err.Error() {
			t.Errorf("text %d: Expected error '%s', got '%s'", i, tt.err, err)
		}
	}
}

func TestCaptureErrors(t *testing.T) {
	t.Run("NoError", func(t *testing.T) {
		msg, err := nrpc.CaptureErrors(func() (proto.Message, error) {
			return &DummyMessage{Foobar: "Hi"}, nil
		})
		if err != nil {
			t.Error("Unexpected error:", err)
		}
		dm, ok := msg.(*DummyMessage)
		if !ok {
			t.Error("Expected a DummyMessage, got", msg)
		}
		if dm.Foobar != "Hi" {
			t.Error("Message was not passed properly")
		}
	})
	t.Run("ClientError", func(t *testing.T) {
		msg, err := nrpc.CaptureErrors(func() (proto.Message, error) {
			return nil, fmt.Errorf("anerror")
		})
		if err == nil {
			t.Fatal("Expected an error, got nothing")
		}
		if err.Type != nrpc.Error_CLIENT {
			t.Errorf("Invalid error type. Expected 'CLIENT' (0), got %s", err.Type)
		}
		if err.Message != "anerror" {
			t.Error("Unexpected error message. Expected 'anerror', got", err.Message)
		}
		if msg != nil {
			t.Error("Expected a nil msg, got", msg)
		}
	})
	t.Run("DirectError", func(t *testing.T) {
		msg, err := nrpc.CaptureErrors(func() (proto.Message, error) {
			return nil, &nrpc.Error{Type: nrpc.Error_SERVER, Message: "anerror"}
		})
		if err == nil {
			t.Fatal("Expected an error, got nothing")
		}
		if err.Type != nrpc.Error_SERVER {
			t.Errorf("Invalid error type. Expected 'SERVER' (1), got %s", err.Type)
		}
		if err.Message != "anerror" {
			t.Error("Unexpected error message. Expected 'anerror', got", err.Message)
		}
		if msg != nil {
			t.Error("Expected a nil msg, got", msg)
		}
	})
	t.Run("ServerError", func(t *testing.T) {
		msg, err := nrpc.CaptureErrors(func() (proto.Message, error) {
			panic("panicking")
		})
		if err == nil {
			t.Fatal("Expected an error, got nothing")
		}
		if err.Type != nrpc.Error_SERVER {
			t.Errorf("Invalid error type. Expected 'SERVER' (1), got %s", err.Type)
		}
		if err.Message != "panicking" {
			t.Error("Unexpected error message. Expected 'panicking', got", err.Message)
		}
		if msg != nil {
			t.Error("Expected a nil msg, got", msg)
		}
	})
}
