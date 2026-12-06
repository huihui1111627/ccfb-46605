package proto

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	cases := []*Frame{
		{Type: TypeHello, StreamID: 0, Payload: nil},
		{Type: TypeData, StreamID: 1, Payload: []byte("audio-fragment")},
		{Type: TypeData, StreamID: 0x80000002, Payload: bytes.Repeat([]byte{0x00, 0xff, 0x5a}, 5000)},
		{Type: TypeTrailer, Flags: FlagEnd, StreamID: 9, Payload: EncodeHeaders([]HeaderField{{K: "X-Checksum-SHA256", V: "abc"}})},
	}
	for i, f := range cases {
		buf := f.Encode()
		if len(buf) != HeaderSize+len(f.Payload) {
			t.Fatalf("case %d: encoded length %d want %d", i, len(buf), HeaderSize+len(f.Payload))
		}
		rf, err := ReadFrame(bytes.NewReader(buf))
		if err != nil {
			t.Fatalf("case %d: ReadFrame: %v", i, err)
		}
		if rf.Type != f.Type || rf.Flags != f.Flags || rf.StreamID != f.StreamID || !bytes.Equal(rf.Payload, f.Payload) {
			t.Fatalf("case %d: roundtrip mismatch: %+v vs %+v", i, rf, f)
		}
	}
}

func TestReadFramesConcatenated(t *testing.T) {
	var buf bytes.Buffer
	want := []*Frame{
		{Type: TypeRequest, StreamID: 1, Payload: []byte("a")},
		{Type: TypeWindowSet, StreamID: 3, Payload: []byte("bb")},
		{Type: TypeCancel, StreamID: 5, Payload: []byte{1}},
	}
	for _, f := range want {
		buf.Write(f.Encode())
	}
	r := bytes.NewReader(buf.Bytes())
	for i, w := range want {
		f, err := ReadFrame(r)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if f.StreamID != w.StreamID || f.Type != w.Type || !bytes.Equal(f.Payload, w.Payload) {
			t.Fatalf("frame %d mismatch", i)
		}
	}
	if _, err := ReadFrame(r); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after last frame, got %v", err)
	}
}

func TestFrameCorruptionDetected(t *testing.T) {
	f := &Frame{Type: TypeData, StreamID: 7, Payload: []byte("correct-payload-bytes")}
	badCRC := f.Encode()
	badCRC[HeaderSize] ^= 0xff // flip a payload byte without updating CRC
	if _, err := ReadFrame(bytes.NewReader(badCRC)); !errors.Is(err, ErrBadCRC) {
		t.Fatalf("want ErrBadCRC, got %v", err)
	}

	badMagic := f.Encode()
	badMagic[0] = 'X'
	if _, err := ReadFrame(bytes.NewReader(badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("want ErrBadMagic, got %v", err)
	}
}

func TestMessageCodecs(t *testing.T) {
	req := RequestMsg{
		Key: "audio/zh/spot-03.aud", Lang: "zh", Group: "g-1",
		Priority: 220, Weight: 4, InitialWindow: 65536, Deps: []uint32{2, 4},
	}
	if got, err := DecodeRequest(req.Encode()); err != nil || !reflect.DeepEqual(got, req) {
		t.Fatalf("Request codec: %+v err=%v", got, err)
	}

	win := WindowMsg{Window: 1<<20 - 1, Recv: 12345}
	if got, err := DecodeWindow(win.Encode()); err != nil || got != win {
		t.Fatalf("Window codec: %+v err=%v", got, err)
	}

	ack := ReplaceAckMsg{OldGroup: "g1", Refunded: 40960, Stopped: []StreamRecon{
		{StreamID: 1, Sent: 20480, Reason: ReasonReplaced},
		{StreamID: 3, Sent: 20480, Reason: ReasonReplaced},
	}}
	if got, err := DecodeReplaceAck(ack.Encode()); err != nil ||
		got.OldGroup != ack.OldGroup || got.Refunded != ack.Refunded || len(got.Stopped) != 2 ||
		got.Stopped[1] != ack.Stopped[1] {
		t.Fatalf("ReplaceAck codec: %+v err=%v", got, err)
	}

	push := PushMsg{Key: "subtitle/ja/spot-07.vtt", Lang: "ja", Group: "g", Size: 4096,
		SHA256: "deadbeef", ForStream: 1, Reason: "predicted-subtitle"}
	if got, err := DecodePush(push.Encode()); err != nil || got != push {
		t.Fatalf("Push codec: %+v err=%v", got, err)
	}

	pa := PushAckMsg{Accept: true, InitialWindow: 32768, Reason: "predicted-needed"}
	if got, err := DecodePushAck(pa.Encode()); err != nil || got != pa {
		t.Fatalf("PushAck codec: %+v err=%v", got, err)
	}

	pr := PriorityMsg{Priority: 255, Weight: 8}
	if got, err := DecodePriority(pr.Encode()); err != nil || got != pr {
		t.Fatalf("Priority codec: %+v err=%v", got, err)
	}

	hs := []HeaderField{{K: ":status", V: "200"}, {K: "X-Hint-Seq", V: "1"}, {K: "X-Empty", V: ""}}
	decoded, err := DecodeHeaders(EncodeHeaders(hs))
	if err != nil || len(decoded) != len(hs) {
		t.Fatalf("Headers codec: %+v err=%v", decoded, err)
	}
	for i := range hs {
		if decoded[i] != hs[i] {
			t.Fatalf("header %d mismatch: %+v vs %+v", i, decoded[i], hs[i])
		}
	}
}

func TestTypeNames(t *testing.T) {
	if TypeName(TypeWindowSet) != "WINDOW_SET" || TypeName(250) != "TYPE_250" {
		t.Fatal("TypeName mapping broken")
	}
}
