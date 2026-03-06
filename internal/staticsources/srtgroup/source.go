// Package srtgroup contains the SRT group static source with multi-path routing and failover.
package srtgroup

import (
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluenviron/gortsplib/v5/pkg/description"
	srt "github.com/datarhei/gosrt"

	"github.com/bluenviron/mediamtx/internal/conf"
	"github.com/bluenviron/mediamtx/internal/defs"
	"github.com/bluenviron/mediamtx/internal/errordumper"
	"github.com/bluenviron/mediamtx/internal/logger"
	"github.com/bluenviron/mediamtx/internal/protocols/mpegts"
	"github.com/bluenviron/mediamtx/internal/stream"
)

const (
	memberRetryPause = 2 * time.Second
	discardBufSize   = 4096
)

const (
	roleStandby int32 = iota
	roleActive
)

type parent interface {
	logger.Writer
	SetReady(req defs.PathSourceStaticSetReadyReq) defs.PathSourceStaticSetReadyRes
	SetNotReady(req defs.PathSourceStaticSetNotReadyReq)
}

type memberEvent struct {
	memberIdx int
	eventType string // "connected", "ready", "failed", "stats"
	desc      *description.Session
	stats     srt.Statistics
	err       error
}

type memberConn struct {
	url         string
	index       int
	readTimeout time.Duration
	role        atomic.Int32

	// subStream is set by the scorer once the path is ready.
	subStream atomic.Pointer[stream.SubStream]
}

// Source is an SRT group static source that connects to multiple SRT endpoints
// simultaneously and routes from the best one based on path scoring.
type Source struct {
	ReadTimeout      conf.Duration
	Sources          []string
	Mode             string
	ProbeInterval    time.Duration
	SwitchThreshold  float64
	SwitchCount      int
	DualSendDuration time.Duration
	Parent           parent
}

// Log implements logger.Writer.
func (s *Source) Log(level logger.Level, format string, args ...any) {
	s.Parent.Log(level, "[SRT group source] "+format, args...)
}

// Run implements StaticSource.
func (s *Source) Run(params defs.StaticSourceRunParams) error {
	s.Log(logger.Info, "connecting to %d SRT sources (mode: %s)", len(s.Sources), s.Mode)

	events := make(chan memberEvent, len(s.Sources)*4)

	var wg sync.WaitGroup

	members := make([]*memberConn, len(s.Sources))
	for i, u := range s.Sources {
		m := &memberConn{
			url:         u,
			index:       i,
			readTimeout: time.Duration(s.ReadTimeout),
		}
		m.role.Store(roleStandby)
		members[i] = m

		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runMember(params, m, events)
		}()
	}

	err := s.runScorer(params, members, events)
	wg.Wait()
	return err
}

func (s *Source) runMember(params defs.StaticSourceRunParams, m *memberConn, events chan<- memberEvent) {
	for {
		err := s.runMemberOnce(params, m, events)
		if err != nil {
			events <- memberEvent{
				memberIdx: m.index,
				eventType: "failed",
				err:       err,
			}
		}

		select {
		case <-params.Context.Done():
			return
		case <-time.After(memberRetryPause):
		}
	}
}

func (s *Source) runMemberOnce(params defs.StaticSourceRunParams, m *memberConn, events chan<- memberEvent) error {
	s.Log(logger.Debug, "member %d: connecting to %s", m.index, m.url)

	srtConf := srt.DefaultConfig()
	address, err := srtConf.UnmarshalURL(m.url)
	if err != nil {
		return err
	}

	err = srtConf.Validate()
	if err != nil {
		return err
	}

	sconn, err := srt.Dial("srt", address, srtConf)
	if err != nil {
		return err
	}
	defer sconn.Close()

	s.Log(logger.Info, "member %d: connected to %s", m.index, m.url)

	// Notify scorer that connection is established
	events <- memberEvent{
		memberIdx: m.index,
		eventType: "connected",
	}

	// Start probe ticker
	probeTicker := time.NewTicker(s.ProbeInterval)
	defer probeTicker.Stop()

	// Main read loop. Switches between standby mode (raw reads) and
	// active mode (MPEG-TS parsed reads forwarded to stream).
	discardBuf := make([]byte, discardBufSize)
	var activeReader *mpegts.EnhancedReader
	var activeDecodeErrors *errordumper.Dumper

	for {
		select {
		case <-params.Context.Done():
			if activeDecodeErrors != nil {
				activeDecodeErrors.Stop()
			}
			return nil
		case <-probeTicker.C:
			var stats srt.Statistics
			sconn.Stats(&stats)
			events <- memberEvent{
				memberIdx: m.index,
				eventType: "stats",
				stats:     stats,
			}
		default:
		}

		isActive := m.role.Load() == roleActive

		if isActive && activeReader == nil {
			// Transition to active: initialize MPEG-TS reader
			sconn.SetReadDeadline(time.Now().Add(m.readTimeout))
			r := &mpegts.EnhancedReader{R: sconn}
			err = r.Initialize()
			if err != nil {
				return err
			}

			decodeErrors := &errordumper.Dumper{
				OnReport: func(val uint64, last error) {
					if val == 1 {
						s.Log(logger.Warn, "member %d: decode error: %v", m.index, last)
					} else {
						s.Log(logger.Warn, "member %d: %d decode errors, last was: %v", m.index, val, last)
					}
				},
			}
			decodeErrors.Start()
			activeDecodeErrors = decodeErrors

			r.OnDecodeError(func(err error) {
				decodeErrors.Add(err)
			})

			var subStream *stream.SubStream
			medias, err := mpegts.ToStream(r, &subStream, s)
			if err != nil {
				decodeErrors.Stop()
				activeDecodeErrors = nil
				return err
			}

			// Notify scorer that parsed stream is ready
			events <- memberEvent{
				memberIdx: m.index,
				eventType: "ready",
				desc:      &description.Session{Medias: medias},
			}

			// Wait for subStream to be set
			for {
				if ss := m.subStream.Load(); ss != nil {
					subStream = ss
					break
				}
				select {
				case <-params.Context.Done():
					decodeErrors.Stop()
					return nil
				case <-time.After(10 * time.Millisecond):
				}
			}

			activeReader = r
		} else if !isActive && activeReader != nil {
			// Transition to standby: stop parsed reading
			if activeDecodeErrors != nil {
				activeDecodeErrors.Stop()
				activeDecodeErrors = nil
			}
			activeReader = nil
		}

		sconn.SetReadDeadline(time.Now().Add(m.readTimeout))

		if activeReader != nil {
			err = activeReader.Read()
			if err != nil {
				if activeDecodeErrors != nil {
					activeDecodeErrors.Stop()
					activeDecodeErrors = nil
				}
				return err
			}
		} else {
			// Standby: raw read to keep SRT connection alive
			_, err = sconn.Read(discardBuf)
			if err != nil {
				if err == io.EOF {
					return err
				}
				return err
			}
		}
	}
}

func pathScore(stats srt.Statistics) float64 {
	rtt := stats.Instantaneous.MsRTT
	lossRate := stats.Instantaneous.PktRecvLossRate
	retrans := float64(stats.Accumulated.PktRetrans)
	recv := float64(stats.Accumulated.PktRecv)

	retransRate := 0.0
	if recv > 0 {
		retransRate = retrans / recv
	}

	return rtt + (lossRate * 100) + (retransRate * 50)
}

type memberState struct {
	connected   bool
	ready       bool
	score       float64
	betterCount int
	desc        *description.Session
}

func (s *Source) runScorer(
	params defs.StaticSourceRunParams,
	members []*memberConn,
	events <-chan memberEvent,
) error {
	states := make([]memberState, len(members))
	activeMember := -1
	pathReady := false

	setActive := func(idx int) {
		if activeMember >= 0 {
			members[activeMember].role.Store(roleStandby)
		}
		members[idx].role.Store(roleActive)
		activeMember = idx
		s.Log(logger.Info, "member %d is now active (score: %.2f, url: %s)",
			idx, states[idx].score, s.Sources[idx])
	}

	promoteNext := func(excludeIdx int) {
		bestIdx := -1
		bestScore := math.MaxFloat64

		for i, st := range states {
			if st.connected && i != excludeIdx && st.score < bestScore {
				bestScore = st.score
				bestIdx = i
			}
		}

		if bestIdx >= 0 {
			setActive(bestIdx)
			s.Log(logger.Info, "failover: switched to member %d", bestIdx)
		} else {
			activeMember = -1
			if pathReady {
				s.Parent.SetNotReady(defs.PathSourceStaticSetNotReadyReq{})
				pathReady = false
				s.Log(logger.Warn, "all members disconnected")
			}
		}
	}

	for {
		select {
		case <-params.Context.Done():
			return nil

		case ev := <-events:
			switch ev.eventType {
			case "connected":
				states[ev.memberIdx].connected = true
				states[ev.memberIdx].score = math.MaxFloat64
				s.Log(logger.Debug, "member %d: connected", ev.memberIdx)

				// In lowestLatency mode, first connected member becomes active
				// immediately so it can initialize MPEG-TS parsing.
				// In failover mode, prefer lower-indexed members.
				if activeMember < 0 {
					setActive(ev.memberIdx)
				} else if s.Mode == "failover" && ev.memberIdx < activeMember {
					setActive(ev.memberIdx)
				}

			case "ready":
				states[ev.memberIdx].ready = true
				states[ev.memberIdx].desc = ev.desc
				s.Log(logger.Info, "member %d: stream ready", ev.memberIdx)

				if !pathReady {
					res := s.Parent.SetReady(defs.PathSourceStaticSetReadyReq{
						Desc:          ev.desc,
						UseRTPPackets: false,
						ReplaceNTP:    true,
					})
					if res.Err != nil {
						return res.Err
					}
					pathReady = true

					for _, m := range members {
						m.subStream.Store(res.SubStream)
					}
				}

			case "failed":
				wasConnected := states[ev.memberIdx].connected
				states[ev.memberIdx].connected = false
				states[ev.memberIdx].ready = false
				states[ev.memberIdx].score = math.MaxFloat64
				states[ev.memberIdx].betterCount = 0

				if wasConnected {
					s.Log(logger.Warn, "member %d: failed: %v", ev.memberIdx, ev.err)
				} else {
					s.Log(logger.Debug, "member %d: connection failed: %v", ev.memberIdx, ev.err)
				}

				if ev.memberIdx == activeMember {
					promoteNext(ev.memberIdx)
				}

			case "stats":
				score := pathScore(ev.stats)
				states[ev.memberIdx].score = score

				if s.Mode != "lowestLatency" || activeMember < 0 {
					continue
				}

				if ev.memberIdx != activeMember && states[ev.memberIdx].connected {
					activeScore := states[activeMember].score
					if activeScore > 0 && score < activeScore*(1-s.SwitchThreshold) {
						states[ev.memberIdx].betterCount++
					} else {
						states[ev.memberIdx].betterCount = 0
					}

					if states[ev.memberIdx].betterCount >= s.SwitchCount {
						s.Log(logger.Info, "latency switch: member %d (score %.2f) -> member %d (score %.2f)",
							activeMember, activeScore, ev.memberIdx, score)

						if s.DualSendDuration > 0 {
							members[ev.memberIdx].role.Store(roleActive)
							oldActive := activeMember
							go func() {
								time.Sleep(s.DualSendDuration)
								members[oldActive].role.Store(roleStandby)
							}()
						} else {
							members[activeMember].role.Store(roleStandby)
							members[ev.memberIdx].role.Store(roleActive)
						}

						activeMember = ev.memberIdx
						for i := range states {
							states[i].betterCount = 0
						}
					}
				}
			}
		}
	}
}

// APISourceDescribe implements StaticSource.
func (*Source) APISourceDescribe() *defs.APIPathSource {
	return &defs.APIPathSource{
		Type: "srtGroupSource",
		ID:   "",
	}
}
