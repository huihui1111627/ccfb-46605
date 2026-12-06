// Package proto defines GuideFlow's custom binary framing protocol and the
// binary payload codecs for every control message.
//
// Frame layout (all integers big-endian), fixed 18-byte header:
//
//	Offset  Size  Field
//	0       2     Magic = 0x4D58 ("MX")
//	2       1     Protocol version (1)
//	3       1     Frame type
//	4       1     Flags (bit0 = END_STREAM)
//	5       1     Reserved
//	6       4     Stream ID (0 = connection-level)
//	10      4     Payload length
//	14      4     CRC32-IEEE of the payload
//	18      ..    Payload
package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	Magic0     byte = 0x4D
	Magic1     byte = 0x58
	Version    byte = 1
	HeaderSize      = 18
	// MaxPayload is the protocol-level ceiling; the mux chunks DATA far below it.
	MaxPayload = 1 << 24
)

// Frame types.
const (
	TypeHello      uint8 = 1  // C->S handshake (device identity)
	TypeHelloAck   uint8 = 2  // S->C handshake reply
	TypeRequest    uint8 = 3  // C->S open a resource request
	TypeHint       uint8 = 4  // S->C provisional response headers (may repeat)
	TypeHeaders    uint8 = 5  // S->C formal response headers
	TypeData       uint8 = 6  // S->C resource data chunk
	TypeTrailer    uint8 = 7  // S->C trailing fields + END_STREAM
	TypeWindowSet  uint8 = 8  // C->S absolute receive-margin grant (+recv)
	TypeCancel     uint8 = 9  // C->S cancel a request
	TypePush       uint8 = 10 // S->C unsolicited push announcement
	TypePushAck    uint8 = 11 // C->S accept/reject a push (+initial window)
	TypeReplace    uint8 = 12 // C->S replace a language group
	TypeReplaceAck uint8 = 13 // S->C replacement reconciliation
	TypePriority   uint8 = 14 // C->S change priority/weight mid-flight
	TypePing       uint8 = 15
	TypePingAck    uint8 = 16
	TypeError      uint8 = 17 // stream or connection error
)

// Flags.
const (
	FlagEnd   uint8 = 0x01 // END_STREAM: terminal frame of a stream
	FlagReset uint8 = 0x02 // stream was reset/replaced by sender
)

// Cancel / error reasons.
const (
	ReasonUserCancel   uint8 = 1
	ReasonReplaced     uint8 = 2
	ReasonPushRejected uint8 = 3
	ReasonDepFailed    uint8 = 4
	ReasonTimeout      uint8 = 5
	ReasonProtocol     uint8 = 6
)

// Frame is one decoded protocol frame.
type Frame struct {
	Type     uint8
	Flags    uint8
	StreamID uint32
	Payload  []byte
}

// TypeName returns the human-readable frame type name (used by the dashboard).
func TypeName(t uint8) string {
	switch t {
	case TypeHello:
		return "HELLO"
	case TypeHelloAck:
		return "HELLO_ACK"
	case TypeRequest:
		return "REQUEST"
	case TypeHint:
		return "HINT"
	case TypeHeaders:
		return "HEADERS"
	case TypeData:
		return "DATA"
	case TypeTrailer:
		return "TRAILER"
	case TypeWindowSet:
		return "WINDOW_SET"
	case TypeCancel:
		return "CANCEL"
	case TypePush:
		return "PUSH"
	case TypePushAck:
		return "PUSH_ACK"
	case TypeReplace:
		return "REPLACE"
	case TypeReplaceAck:
		return "REPLACE_ACK"
	case TypePriority:
		return "PRIORITY"
	case TypePing:
		return "PING"
	case TypePingAck:
		return "PING_ACK"
	case TypeError:
		return "ERROR"
	default:
		return fmt.Sprintf("TYPE_%d", t)
	}
}

var crcTable = crc32.MakeTable(crc32.IEEE)

// Encode serializes the frame into a freshly allocated byte slice.
func (f *Frame) Encode() []byte {
	if len(f.Payload) > MaxPayload {
		panic("proto: payload too large")
	}
	buf := make([]byte, HeaderSize+len(f.Payload))
	buf[0] = Magic0
	buf[1] = Magic1
	buf[2] = Version
	buf[3] = f.Type
	buf[4] = f.Flags
	buf[5] = 0
	binary.BigEndian.PutUint32(buf[6:10], f.StreamID)
	binary.BigEndian.PutUint32(buf[10:14], uint32(len(f.Payload)))
	binary.BigEndian.PutUint32(buf[14:18], crc32.Checksum(f.Payload, crcTable))
	copy(buf[HeaderSize:], f.Payload)
	return buf
}

// WriteFrame encodes and writes one full frame in a single Write call so that
// the simulated link sees exact frame boundaries and wire ordering.
func WriteFrame(w io.Writer, f *Frame) error {
	buf := f.Encode()
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}

var (
	ErrBadMagic   = errors.New("proto: bad magic")
	ErrBadVersion = errors.New("proto: unsupported version")
	ErrBadCRC     = errors.New("proto: payload CRC mismatch")
	ErrTooLarge   = errors.New("proto: payload exceeds max")
)

// ReadFrame reads and validates one frame from r.
func ReadFrame(r io.Reader) (*Frame, error) {
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	if hdr[0] != Magic0 || hdr[1] != Magic1 {
		return nil, ErrBadMagic
	}
	if hdr[2] != Version {
		return nil, ErrBadVersion
	}
	n := binary.BigEndian.Uint32(hdr[10:14])
	if n > MaxPayload {
		return nil, ErrTooLarge
	}
	payload := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}
	wantCRC := binary.BigEndian.Uint32(hdr[14:18])
	if crc32.Checksum(payload, crcTable) != wantCRC {
		return nil, ErrBadCRC
	}
	return &Frame{
		Type:     hdr[3],
		Flags:    hdr[4],
		StreamID: binary.BigEndian.Uint32(hdr[6:10]),
		Payload:  payload,
	}, nil
}

// ---- tiny bounded binary encoder/decoder for control payloads ----

// Enc is a little append-only binary builder (big-endian).
type Enc struct{ B []byte }

func (e *Enc) U8(v uint8)   { e.B = append(e.B, v) }
func (e *Enc) U16(v uint16) { e.B = append(e.B, byte(v>>8), byte(v)) }
func (e *Enc) U32(v uint32) {
	e.B = append(e.B, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}
func (e *Enc) U64(v uint64) {
	e.B = append(e.B,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}
func (e *Enc) Str(s string) {
	if len(s) > 65535 {
		panic("proto: string too long")
	}
	e.U16(uint16(len(s)))
	e.B = append(e.B, s...)
}
func (e *Enc) Bytes(b []byte) { e.U32(uint32(len(b))); e.B = append(e.B, b...) }

// Dec is a bounded big-endian reader over a payload.
type Dec struct {
	B   []byte
	Pos int
}

func (d *Dec) remaining() int { return len(d.B) - d.Pos }

func (d *Dec) U8() (uint8, error) {
	if d.remaining() < 1 {
		return 0, io.ErrUnexpectedEOF
	}
	v := d.B[d.Pos]
	d.Pos++
	return v, nil
}

func (d *Dec) U16() (uint16, error) {
	if d.remaining() < 2 {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint16(d.B[d.Pos:])
	d.Pos += 2
	return v, nil
}

func (d *Dec) U32() (uint32, error) {
	if d.remaining() < 4 {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint32(d.B[d.Pos:])
	d.Pos += 4
	return v, nil
}

func (d *Dec) U64() (uint64, error) {
	if d.remaining() < 8 {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint64(d.B[d.Pos:])
	d.Pos += 8
	return v, nil
}

func (d *Dec) Str() (string, error) {
	n, err := d.U16()
	if err != nil {
		return "", err
	}
	if d.remaining() < int(n) {
		return "", io.ErrUnexpectedEOF
	}
	s := string(d.B[d.Pos : d.Pos+int(n)])
	d.Pos += int(n)
	return s, nil
}

func (d *Dec) Bytes() ([]byte, error) {
	n, err := d.U32()
	if err != nil {
		return nil, err
	}
	if d.remaining() < int(n) {
		return nil, io.ErrUnexpectedEOF
	}
	b := d.B[d.Pos : d.Pos+int(n)]
	d.Pos += int(n)
	return b, nil
}

// ---- header fields (HINT / HEADERS / TRAILER) ----

// HeaderField is one key/value metadata pair.
type HeaderField struct{ K, V string }

func EncodeHeaders(fs []HeaderField) []byte {
	e := Enc{}
	e.U16(uint16(len(fs)))
	for _, f := range fs {
		e.Str(f.K)
		e.Str(f.V)
	}
	return e.B
}

func DecodeHeaders(b []byte) ([]HeaderField, error) {
	d := Dec{B: b}
	n, err := d.U16()
	if err != nil {
		return nil, err
	}
	fs := make([]HeaderField, 0, n)
	for i := uint16(0); i < n; i++ {
		k, err := d.Str()
		if err != nil {
			return nil, err
		}
		v, err := d.Str()
		if err != nil {
			return nil, err
		}
		fs = append(fs, HeaderField{K: k, V: v})
	}
	return fs, nil
}

// ---- message structs and codecs ----

type HelloMsg struct {
	DeviceID string
	ProtoVer uint8
	MaxFrame uint32
}

func (m HelloMsg) Encode() []byte {
	e := Enc{}
	e.U8(m.ProtoVer)
	e.U32(m.MaxFrame)
	e.Str(m.DeviceID)
	return e.B
}

func DecodeHello(b []byte) (HelloMsg, error) {
	d := Dec{B: b}
	v, err := d.U8()
	if err != nil {
		return HelloMsg{}, err
	}
	mf, err := d.U32()
	if err != nil {
		return HelloMsg{}, err
	}
	id, err := d.Str()
	if err != nil {
		return HelloMsg{}, err
	}
	return HelloMsg{DeviceID: id, ProtoVer: v, MaxFrame: mf}, nil
}

type HelloAckMsg struct {
	ServerID  string
	SessionID string
}

func (m HelloAckMsg) Encode() []byte {
	e := Enc{}
	e.Str(m.ServerID)
	e.Str(m.SessionID)
	return e.B
}

func DecodeHelloAck(b []byte) (HelloAckMsg, error) {
	d := Dec{B: b}
	s, err := d.Str()
	if err != nil {
		return HelloAckMsg{}, err
	}
	t, err := d.Str()
	if err != nil {
		return HelloAckMsg{}, err
	}
	return HelloAckMsg{ServerID: s, SessionID: t}, nil
}

// RequestMsg opens a client-initiated stream.
type RequestMsg struct {
	Key           string   // resource path, e.g. "audio/zh/spot-12.mp3"
	Lang          string   // language code
	Group         string   // replacement group, e.g. "lang:zh:session:7"
	Priority      uint8    // 0..255, higher wins
	Weight        uint16   // weighted share inside one priority level
	InitialWindow uint64   // receiver margin the client grants for this stream
	Deps          []uint32 // stream IDs this request depends on
}

func (m RequestMsg) Encode() []byte {
	e := Enc{}
	e.Str(m.Key)
	e.Str(m.Lang)
	e.Str(m.Group)
	e.U8(m.Priority)
	e.U16(m.Weight)
	e.U64(m.InitialWindow)
	e.U16(uint16(len(m.Deps)))
	for _, d := range m.Deps {
		e.U32(d)
	}
	return e.B
}

func DecodeRequest(b []byte) (RequestMsg, error) {
	d := Dec{B: b}
	key, err := d.Str()
	if err != nil {
		return RequestMsg{}, err
	}
	lang, err := d.Str()
	if err != nil {
		return RequestMsg{}, err
	}
	group, err := d.Str()
	if err != nil {
		return RequestMsg{}, err
	}
	prio, err := d.U8()
	if err != nil {
		return RequestMsg{}, err
	}
	weight, err := d.U16()
	if err != nil {
		return RequestMsg{}, err
	}
	win, err := d.U64()
	if err != nil {
		return RequestMsg{}, err
	}
	dn, err := d.U16()
	if err != nil {
		return RequestMsg{}, err
	}
	deps := make([]uint32, 0, dn)
	for i := uint16(0); i < dn; i++ {
		v, err := d.U32()
		if err != nil {
			return RequestMsg{}, err
		}
		deps = append(deps, v)
	}
	return RequestMsg{
		Key: key, Lang: lang, Group: group, Priority: prio,
		Weight: weight, InitialWindow: win, Deps: deps,
	}, nil
}

// WindowMsg is the receiver's absolute grant ceiling M plus the cumulative
// payload bytes it has actually received on the stream.
type WindowMsg struct {
	Window uint64 // absolute allowed-send ceiling (bytes sent may not exceed it)
	Recv   uint64 // cumulative payload bytes received by this receiver
}

func (m WindowMsg) Encode() []byte {
	e := Enc{}
	e.U64(m.Window)
	e.U64(m.Recv)
	return e.B
}

func DecodeWindow(b []byte) (WindowMsg, error) {
	d := Dec{B: b}
	w, err := d.U64()
	if err != nil {
		return WindowMsg{}, err
	}
	r, err := d.U64()
	if err != nil {
		return WindowMsg{}, err
	}
	return WindowMsg{Window: w, Recv: r}, nil
}

type CancelMsg struct {
	Reason uint8
}

func (m CancelMsg) Encode() []byte { e := Enc{}; e.U8(m.Reason); return e.B }
func DecodeCancel(b []byte) (CancelMsg, error) {
	d := Dec{B: b}
	r, err := d.U8()
	return CancelMsg{Reason: r}, err
}

// PushMsg announces a server-predicted resource on a new server-owned stream ID.
type PushMsg struct {
	Key       string
	Lang      string
	Group     string
	Size      uint64
	SHA256    string
	ForStream uint32 // the request this push was predicted for (0 if none)
	Reason    string
}

func (m PushMsg) Encode() []byte {
	e := Enc{}
	e.Str(m.Key)
	e.Str(m.Lang)
	e.Str(m.Group)
	e.U64(m.Size)
	e.Str(m.SHA256)
	e.U32(m.ForStream)
	e.Str(m.Reason)
	return e.B
}

func DecodePush(b []byte) (PushMsg, error) {
	d := Dec{B: b}
	key, err := d.Str()
	if err != nil {
		return PushMsg{}, err
	}
	lang, err := d.Str()
	if err != nil {
		return PushMsg{}, err
	}
	group, err := d.Str()
	if err != nil {
		return PushMsg{}, err
	}
	size, err := d.U64()
	if err != nil {
		return PushMsg{}, err
	}
	sha, err := d.Str()
	if err != nil {
		return PushMsg{}, err
	}
	fs, err := d.U32()
	if err != nil {
		return PushMsg{}, err
	}
	reason, err := d.Str()
	if err != nil {
		return PushMsg{}, err
	}
	return PushMsg{Key: key, Lang: lang, Group: group, Size: size,
		SHA256: sha, ForStream: fs, Reason: reason}, nil
}

// PushAckMsg accepts or rejects a push. On accept it carries the stream's
// initial receive margin.
type PushAckMsg struct {
	Accept        bool
	InitialWindow uint64
	Reason        string
}

func (m PushAckMsg) Encode() []byte {
	e := Enc{}
	if m.Accept {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.U64(m.InitialWindow)
	e.Str(m.Reason)
	return e.B
}

func DecodePushAck(b []byte) (PushAckMsg, error) {
	d := Dec{B: b}
	a, err := d.U8()
	if err != nil {
		return PushAckMsg{}, err
	}
	w, err := d.U64()
	if err != nil {
		return PushAckMsg{}, err
	}
	r, err := d.Str()
	if err != nil {
		return PushAckMsg{}, err
	}
	return PushAckMsg{Accept: a == 1, InitialWindow: w, Reason: r}, nil
}

type ReplaceMsg struct {
	OldGroup string
	NewGroup string
	Lang     string
}

func (m ReplaceMsg) Encode() []byte {
	e := Enc{}
	e.Str(m.OldGroup)
	e.Str(m.NewGroup)
	e.Str(m.Lang)
	return e.B
}

func DecodeReplace(b []byte) (ReplaceMsg, error) {
	d := Dec{B: b}
	o, err := d.Str()
	if err != nil {
		return ReplaceMsg{}, err
	}
	n, err := d.Str()
	if err != nil {
		return ReplaceMsg{}, err
	}
	l, err := d.Str()
	if err != nil {
		return ReplaceMsg{}, err
	}
	return ReplaceMsg{OldGroup: o, NewGroup: n, Lang: l}, nil
}

// StreamRecon is per-old-stream reconciliation data in ReplaceAck.
type StreamRecon struct {
	StreamID uint32
	Sent     uint64 // payload bytes the server wrote
	Reason   uint8  // terminal reason
}

type ReplaceAckMsg struct {
	OldGroup string
	Stopped  []StreamRecon
	Refunded uint64 // receiver buffer bytes released for the group (filled by client side view? server reports sent)
}

func (m ReplaceAckMsg) Encode() []byte {
	e := Enc{}
	e.Str(m.OldGroup)
	e.U16(uint16(len(m.Stopped)))
	for _, s := range m.Stopped {
		e.U32(s.StreamID)
		e.U64(s.Sent)
		e.U8(s.Reason)
	}
	e.U64(m.Refunded)
	return e.B
}

func DecodeReplaceAck(b []byte) (ReplaceAckMsg, error) {
	d := Dec{B: b}
	g, err := d.Str()
	if err != nil {
		return ReplaceAckMsg{}, err
	}
	n, err := d.U16()
	if err != nil {
		return ReplaceAckMsg{}, err
	}
	ss := make([]StreamRecon, 0, n)
	for i := uint16(0); i < n; i++ {
		id, err := d.U32()
		if err != nil {
			return ReplaceAckMsg{}, err
		}
		sent, err := d.U64()
		if err != nil {
			return ReplaceAckMsg{}, err
		}
		r, err := d.U8()
		if err != nil {
			return ReplaceAckMsg{}, err
		}
		ss = append(ss, StreamRecon{StreamID: id, Sent: sent, Reason: r})
	}
	ref, err := d.U64()
	if err != nil {
		return ReplaceAckMsg{}, err
	}
	return ReplaceAckMsg{OldGroup: g, Stopped: ss, Refunded: ref}, nil
}

type PriorityMsg struct {
	Priority uint8
	Weight   uint16
}

func (m PriorityMsg) Encode() []byte {
	e := Enc{}
	e.U8(m.Priority)
	e.U16(m.Weight)
	return e.B
}

func DecodePriority(b []byte) (PriorityMsg, error) {
	d := Dec{B: b}
	p, err := d.U8()
	if err != nil {
		return PriorityMsg{}, err
	}
	w, err := d.U16()
	if err != nil {
		return PriorityMsg{}, err
	}
	return PriorityMsg{Priority: p, Weight: w}, nil
}

type ErrorMsg struct {
	Code    uint16
	Message string
}

func (m ErrorMsg) Encode() []byte {
	e := Enc{}
	e.U16(m.Code)
	e.Str(m.Message)
	return e.B
}

func DecodeError(b []byte) (ErrorMsg, error) {
	d := Dec{B: b}
	c, err := d.U16()
	if err != nil {
		return ErrorMsg{}, err
	}
	msg, err := d.Str()
	if err != nil {
		return ErrorMsg{}, err
	}
	return ErrorMsg{Code: c, Message: msg}, nil
}

type PingMsg struct{ Seq uint64 }

func (m PingMsg) Encode() []byte { e := Enc{}; e.U64(m.Seq); return e.B }
func DecodePing(b []byte) (PingMsg, error) {
	d := Dec{B: b}
	s, err := d.U64()
	return PingMsg{Seq: s}, err
}
