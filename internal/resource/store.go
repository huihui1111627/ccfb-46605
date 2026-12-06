// Package resource builds the deterministic scenic-guide catalog: audio
// fragments, subtitles, images and text for several languages and spots.
// Every resource has reproducible byte content and a SHA-256 checksum that
// travels in response/trailer headers for end-to-end verification.
package resource

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math/rand"
	"strings"
	"sync"

	"guideflow/internal/mux"
	"guideflow/internal/proto"
)

const (
	KindAudio    = "audio"
	KindSubtitle = "subtitle"
	KindImage    = "image"
	KindText     = "text"
	KindPush     = "push" // generic marker; real kind still in Key
)

var Languages = []string{"zh", "en", "ja", "fr"}

// Spots are the simulated scenic spots (24).
var Spots = func() []string {
	s := make([]string, 24)
	for i := range s {
		s[i] = fmt.Sprintf("spot-%02d", i+1)
	}
	return s
}()

// Size ranges (bytes) per kind. Audio is the latency-sensitive stream;
// images are the large head-of-line blockers.
var sizeRange = map[string][2]int{
	KindText:     {300, 2200},
	KindSubtitle: {1200, 9000},
	KindAudio:    {12_000, 90_000},
	KindImage:    {30_000, 380_000},
}

// Spec is a catalog entry.
type Spec struct {
	Key  string
	Kind string
	Lang string
	Spot string
	Size uint64
}

// Resource is a fully materialized catalog object.
type Resource struct {
	Spec
	Content []byte
	SHA256  string
}

// Store is the deterministic catalog + content cache.
type Store struct {
	seed    int64
	specs   map[string]Spec
	cacheMu sync.RWMutex
	cache   map[string]*Resource
}

// NewStore builds the catalog with deterministic sizes from seed.
func NewStore(seed int64) *Store {
	return newStore(seed, sizeRange)
}

// NewStressStore builds a smaller catalog so the hundreds-device self-test
// finishes quickly while still exercising large-ish images.
func NewStressStore(seed int64) *Store {
	stress := map[string][2]int{
		KindText:     {200, 1200},
		KindSubtitle: {800, 4000},
		KindAudio:    {6000, 30_000},
		KindImage:    {12_000, 120_000},
	}
	return newStore(seed, stress)
}

func newStore(seed int64, ranges map[string][2]int) *Store {
	st := &Store{seed: seed, specs: make(map[string]Spec), cache: make(map[string]*Resource)}
	r := rand.New(rand.NewSource(seed))
	for _, lang := range Languages {
		for _, spot := range Spots {
			for _, kind := range []string{KindText, KindSubtitle, KindAudio, KindImage} {
				rng := ranges[kind]
				lo, hi := rng[0], rng[1]
				size := lo + r.Intn(hi-lo+1)
				key := Key(kind, lang, spot)
				st.specs[key] = Spec{Key: key, Kind: kind, Lang: lang, Spot: spot, Size: uint64(size)}
			}
		}
	}
	return st
}

// Key builds a resource path.
func Key(kind, lang, spot string) string {
	return fmt.Sprintf("%s/%s/%s.%s", kind, lang, spot, ext(kind))
}

func ext(kind string) string {
	switch kind {
	case KindAudio:
		return "aud"
	case KindSubtitle:
		return "vtt"
	case KindImage:
		return "jpg"
	case KindText:
		return "txt"
	default:
		return "bin"
	}
}

// KindOf parses the kind from a key.
func KindOf(key string) string {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) >= 1 {
		return parts[0]
	}
	return "unknown"
}

// LangOf parses the language from a key.
func LangOf(key string) string {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) >= 2 {
		return parts[1]
	}
	return ""
}

// SpotOf parses the spot id from a key.
func SpotOf(key string) string {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) == 3 {
		name := parts[2]
		if i := strings.LastIndex(name, "."); i >= 0 {
			return name[:i]
		}
		return name
	}
	return ""
}

// SubtitleKeyFor returns the subtitle matching an audio key's lang/spot.
func SubtitleKeyFor(audioKey string) string {
	return Key(KindSubtitle, LangOf(audioKey), SpotOf(audioKey))
}

// AudioKey is a convenience.
func AudioKey(lang, spot string) string    { return Key(KindAudio, lang, spot) }
func SubtitleKey(lang, spot string) string { return Key(KindSubtitle, lang, spot) }
func ImageKey(lang, spot string) string    { return Key(KindImage, lang, spot) }
func TextKey(lang, spot string) string     { return Key(KindText, lang, spot) }

// Specs returns all catalog specs (stable map order is not guaranteed;
// callers that need order should iterate Languages×Spots).
func (s *Store) Spec(key string) (Spec, bool) {
	sp, ok := s.specs[key]
	return sp, ok
}

// Resource materializes (and caches) the deterministic content for key.
func (s *Store) Resource(key string) (*Resource, bool) {
	s.cacheMu.RLock()
	if r, ok := s.cache[key]; ok {
		s.cacheMu.RUnlock()
		return r, true
	}
	s.cacheMu.RUnlock()

	sp, ok := s.specs[key]
	if !ok {
		return nil, false
	}
	content := generateContent(key, int(sp.Size))
	sum := sha256.Sum256(content)
	r := &Resource{Spec: sp, Content: content, SHA256: hex.EncodeToString(sum[:])}

	s.cacheMu.Lock()
	// Another goroutine may have materialized the same key meanwhile.
	if existing, ok := s.cache[key]; ok {
		s.cacheMu.Unlock()
		return existing, true
	}
	s.cache[key] = r
	s.cacheMu.Unlock()
	return r, true
}

// generateContent produces stable, key-derived bytes: a readable header block
// followed by deterministic pseudo-random payload.
func generateContent(key string, size int) []byte {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	r := rand.New(rand.NewSource(int64(h.Sum64())))
	b := make([]byte, size)
	hdr := fmt.Sprintf("GUIDEFLOW-RES v1\nkey=%s\nkind=%s\n", key, KindOf(key))
	hb := []byte(hdr)
	copy(b, hb)
	if size > len(hb) {
		_, _ = r.Read(b[len(hb):])
	}
	// Stamp a trailing marker so truncation/order bugs are visible.
	if size > 16 {
		copy(b[size-8:], []byte("ENDRES01"))
	}
	return b
}

// HintFields returns the provisional hint headers sent before the formal
// response. The client must deliver these to the upper layer in order.
func (r *Resource) HintFields() [][]proto.HeaderField {
	return [][]proto.HeaderField{
		{{K: "X-Hint-Seq", V: "1"}, {K: "X-Hint-Message", V: "locating-resource"}, {K: "X-Hint-Kind", V: r.Kind}},
		{{K: "X-Hint-Seq", V: "2"}, {K: "X-Hint-Message", V: "preparing-fragments"}, {K: "X-Hint-Size", V: fmt.Sprintf("%d", r.Size)}},
	}
}

// HeaderFields are the formal response headers.
func (r *Resource) HeaderFields() []proto.HeaderField {
	return []proto.HeaderField{
		{K: ":status", V: "200"},
		{K: "Content-Type", V: contentType(r.Kind)},
		{K: "X-Guide-Kind", V: r.Kind},
		{K: "X-Lang", V: r.Lang},
		{K: "X-Spot", V: r.Spot},
		{K: "X-Resource-Key", V: r.Key},
		{K: "X-Content-Size", V: fmt.Sprintf("%d", r.Size)},
		{K: "X-Checksum-SHA256", V: r.SHA256},
	}
}

// TrailerFields are the trailing fields sent after all DATA frames
// (checksum verification result, etc.).
func (r *Resource) TrailerFields() []proto.HeaderField {
	return []proto.HeaderField{
		{K: "X-Checksum-SHA256", V: r.SHA256},
		{K: "X-Verify", V: "ok"},
		{K: "X-Frame-Count", V: fmt.Sprintf("%d", (r.Size+uint64(mux.ChunkPayload)-1)/uint64(mux.ChunkPayload))},
	}
}

func contentType(kind string) string {
	switch kind {
	case KindAudio:
		return "audio/guide-aud"
	case KindSubtitle:
		return "text/vtt"
	case KindImage:
		return "image/jpeg"
	case KindText:
		return "text/plain"
	default:
		return "application/octet-stream"
	}
}
