package player

import (
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"os"
	"sync"
	"sync/atomic"

	"github.com/gopxl/beep/v2"
)

// PCMHub fans the player's post-volume stereo frames out to one local reader,
// the bridge. The audio thread never blocks: frames are dropped when no reader
// is attached or when the writer falls behind.
type PCMHub struct {
	rate    int
	ch      chan []byte
	mu      sync.Mutex
	conn    net.Conn
	dropped atomic.Uint64
}

// NewPCMHub creates a hub for f32le stereo frames at rate.
func NewPCMHub(rate int) *PCMHub {
	h := &PCMHub{rate: rate, ch: make(chan []byte, 256)}
	go h.writeLoop()
	return h
}

func (h *PCMHub) writeLoop() {
	for b := range h.ch {
		h.mu.Lock()
		c := h.conn
		h.mu.Unlock()
		if c == nil {
			continue
		}
		if _, err := c.Write(b); err != nil {
			h.Detach(c)
			_ = c.Close()
		}
	}
}

// Rate is the sample rate of the frames.
func (h *PCMHub) Rate() int { return h.rate }

// Attach makes c the current reader, replacing any previous one.
func (h *PCMHub) Attach(c net.Conn) {
	h.mu.Lock()
	old := h.conn
	h.conn = c
	h.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

// Detach clears c when it is still the current reader.
func (h *PCMHub) Detach(c net.Conn) {
	h.mu.Lock()
	if h.conn == c {
		h.conn = nil
	}
	h.mu.Unlock()
}

// Write encodes stereo frames as little-endian float32 and queues them.
func (h *PCMHub) Write(samples [][2]float64) {
	h.mu.Lock()
	active := h.conn != nil
	h.mu.Unlock()
	if !active || len(samples) == 0 {
		return
	}
	b := make([]byte, len(samples)*8)
	for i, s := range samples {
		binary.LittleEndian.PutUint32(b[i*8:], math.Float32bits(float32(s[0])))
		binary.LittleEndian.PutUint32(b[i*8+4:], math.Float32bits(float32(s[1])))
	}
	select {
	case h.ch <- b:
	default:
		h.dropped.Add(1)
	}
}

// ServePCM listens on a Unix socket and attaches one reader at a time. The
// first line is a JSON handshake, then raw f32le stereo frames.
func ServePCM(path string, hub *PCMHub) (stop func(), err error) {
	_ = os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(path)
		return nil, err
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				if _, err := fmt.Fprintf(c, "{\"sampleRate\":%d,\"channels\":2,\"format\":\"f32le\"}\n", hub.Rate()); err != nil {
					return
				}
				hub.Attach(c)
				defer hub.Detach(c)
				buf := make([]byte, 4096)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	return func() {
		_ = ln.Close()
		_ = os.Remove(path)
	}, nil
}

type pcmStreamer struct {
	s   beep.Streamer
	hub *PCMHub
}

func (p *pcmStreamer) Stream(samples [][2]float64) (int, bool) {
	n, ok := p.s.Stream(samples)
	if n > 0 && p.hub != nil {
		p.hub.Write(samples[:n])
	}
	return n, ok
}

func (p *pcmStreamer) Err() error { return p.s.Err() }

// muteStreamer silences the local output. It sits after the PCM stream tap, so
// muting the host does not mute the stream.
type muteStreamer struct {
	s     beep.Streamer
	muted *atomic.Bool
}

func (m *muteStreamer) Stream(samples [][2]float64) (int, bool) {
	n, ok := m.s.Stream(samples)
	if n > 0 && m.muted.Load() {
		for i := range samples[:n] {
			samples[i][0] = 0
			samples[i][1] = 0
		}
	}
	return n, ok
}

func (m *muteStreamer) Err() error { return m.s.Err() }
