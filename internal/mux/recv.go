package mux

// AppendReceived appends arrived DATA payload to the stream's reassembly
// buffer (the receiver-side slow consumer drains it later).
func (st *Stream) AppendReceived(p []byte) {
	st.recvMu.Lock()
	st.RecvBuf = append(st.RecvBuf, p...)
	st.recvMu.Unlock()
}

// DrainReceived consumes up to n bytes from the front of the reassembly
// buffer and returns how many bytes were consumed.
func (st *Stream) DrainReceived(n int) int {
	st.recvMu.Lock()
	defer st.recvMu.Unlock()
	if n > len(st.RecvBuf) {
		n = len(st.RecvBuf)
	}
	if n <= 0 {
		return 0
	}
	st.RecvBuf = st.RecvBuf[n:]
	return n
}

// RecvBufLen returns the number of reassembled-but-undrained bytes.
func (st *Stream) RecvBufLen() int {
	st.recvMu.Lock()
	defer st.recvMu.Unlock()
	return len(st.RecvBuf)
}

// RecvBuffer returns a copy of the current reassembly buffer (for tests /
// final byte comparison).
func (st *Stream) RecvBuffer() []byte {
	st.recvMu.Lock()
	defer st.recvMu.Unlock()
	out := make([]byte, len(st.RecvBuf))
	copy(out, st.RecvBuf)
	return out
}

// ClearRecv discards undrained reassembly bytes (cancel/replace paths).
func (st *Stream) ClearRecv() {
	st.recvMu.Lock()
	st.RecvBuf = nil
	st.recvMu.Unlock()
}
