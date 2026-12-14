package blobstate

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var errStale = errors.New("Blob state writer changed")
var errRecovering = errors.New("Blob state writer is recovering")

type Options struct {
	Authority                     Authority
	Listen, Advertise             string
	PeerTimeout                   time.Duration
	SegmentBytes, CheckpointBytes uint64
}
type slot struct {
	recovering *recovery
	mu         sync.RWMutex
	engine     *engine
}
type Node struct {
	authority                     Authority
	storage                       Storage
	id, address                   string
	segmentBytes, checkpointBytes uint64
	peerTimeout                   time.Duration
	mu                            sync.Mutex
	slots                         map[string]*slot
	peers                         map[string]*grpc.ClientConn
	server                        *grpc.Server
	listener                      net.Listener
	closed                        bool
	wg                            sync.WaitGroup
	ctx                           context.Context
	cancel                        context.CancelFunc
}

func Open(storage Storage, o Options) (*Node, error) {
	if o.Listen == "" {
		o.Listen = "127.0.0.1:0"
	}
	if o.PeerTimeout == 0 {
		o.PeerTimeout = 5 * time.Second
	}
	if o.SegmentBytes == 0 {
		o.SegmentBytes = 64 << 20
	}
	if o.CheckpointBytes == 0 {
		o.CheckpointBytes = 256 << 20
	}
	l, err := net.Listen("tcp", o.Listen)
	if err != nil {
		return nil, err
	}
	address := o.Advertise
	if address == "" {
		address = l.Addr().String()
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || host == "0.0.0.0" || host == "::" || port == "0" {
		l.Close()
		return nil, errors.New("Blob state peer requires a reachable advertised host and port")
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{storage: storage, id: uuid.NewString(), address: address, segmentBytes: o.SegmentBytes, checkpointBytes: o.CheckpointBytes, peerTimeout: o.PeerTimeout, slots: make(map[string]*slot), peers: make(map[string]*grpc.ClientConn), listener: l, ctx: ctx, cancel: cancel}
	n.authority = o.Authority
	if n.authority != nil {
		if err := n.authority.Start(n.id, address); err != nil {
			cancel()
			l.Close()
			return nil, err
		}
	}
	n.server = grpc.NewServer(grpc.MaxRecvMsgSize(maxFrame+1024), grpc.MaxSendMsgSize(maxFrame+1024))
	n.server.RegisterService(&grpc.ServiceDesc{ServiceName: "vecdb.blobstate.v1.Peer", HandlerType: (*peerService)(nil), Methods: []grpc.MethodDesc{{MethodName: "Execute", Handler: peerHandler}}}, n)
	go n.server.Serve(l)
	return n, nil
}
func (n *Node) getSlot(domain string) (*slot, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	s := n.slots[domain]
	if s == nil {
		s = &slot{}
		n.slots[domain] = s
	}
	return s, nil
}
func (n *Node) enter() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return ErrClosed
	}
	n.wg.Add(1)
	return nil
}
func (n *Node) Execute(ctx context.Context, q Request) (Response, error) {
	if err := n.enter(); err != nil {
		return Response{}, err
	}
	defer n.wg.Done()
	if n.authority != nil {
		return n.managed(ctx, q, false)
	}
	if q.Domain == "" || len(q.Domain) > 4096 {
		return Response{}, errors.New("invalid Blob state domain")
	}
	s, err := n.getSlot(q.Domain)
	if err != nil {
		return Response{}, err
	}
	for attempt := 0; attempt < 4; attempt++ {
		if err = ctx.Err(); err != nil {
			return Response{}, err
		}
		raw, err := n.storage.Root(ctx, q.Domain)
		if err != nil {
			return Response{}, err
		}
		r, err := parseRoot(raw)
		if err != nil {
			return Response{}, err
		}
		if r.Owner == n.id {
			s.mu.Lock()
			e := s.engine
			s.mu.Unlock()
			if e != nil {
				e.mu.RLock()
				match := bytes.Equal(e.raw, raw)
				e.mu.RUnlock()
				if match {
					out, err := n.perform(ctx, e, q)
					if !errors.Is(err, errStale) && !errors.Is(err, ErrUnavailable) {
						return out, err
					}
				}
			}
		} else if r.Owner != "" {
			out, err := n.remote(ctx, r.Address, q)
			if errors.Is(err, errRecovering) {
				timer := time.NewTimer(25 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return out, ctx.Err()
				case <-timer.C:
				}
				attempt--
				continue
			}
			if status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Unavailable {
				// A busy Append/recovery is not proof of process death. Probe
				// outside the per-domain writer queue before fencing a live peer.
				probeCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				alive, probeErr := n.remote(probeCtx, r.Address, Request{Op: "probe", ID: r.Owner})
				cancel()
				if probeErr == nil && alive.Matched {
					return out, err
				}
			}
			if err == nil || (!unreachable(err) && !errors.Is(err, errStale)) {
				return out, err
			}
			// No lease-clock assumption: replacing an unreachable peer is safe
			// only after the new epoch closes the entire previous Blob chain.
		}
		s.mu.Lock()
		latest, err := n.storage.Root(ctx, q.Domain)
		if err == nil && !bytes.Equal(latest, raw) {
			s.mu.Unlock()
			continue
		}
		if err == nil {
			err = n.acquire(ctx, q.Domain, s, raw, r, Term{})
		}
		e := s.engine
		s.mu.Unlock()
		if err != nil {
			if errors.Is(err, errStale) {
				continue
			}
			return Response{}, err
		}
		out, err := n.perform(ctx, e, q)
		if !errors.Is(err, errStale) && !errors.Is(err, ErrUnavailable) {
			return out, err
		}
	}
	return Response{}, errStale
}

func (n *Node) acquire(ctx context.Context, domain string, s *slot, previous []byte, old Root, term Term) error {
	pending := n.pending(ctx, term, domain)
	w, header, err := n.initialized(ctx, term, domain, "journal", frame{Kind: 1, Previous: old.Blob})
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = w.Release(context.Background())
		}
	}()
	r := Root{Format: 1, Epoch: uuid.NewString(), Owner: n.id, Address: n.address, Blob: w.ID()}
	raw, _ := json.Marshal(r)
	matched, err := n.publish(ctx, term, domain, previous, raw)
	if err != nil {
		return err
	}
	if !matched {
		w.finish(true)
		return errStale
	}
	w.finish(false)
	e := &engine{domain: domain, term: term, root: r, live: map[uint64]bool{w.ID(): true}, retired: make(map[uint64]bool), raw: raw, writer: w, bytes: uint64(len(header)), state: newTree(), receipts: newReceipts()}
	if err = n.recover(ctx, e, old.Blob); err != nil {
		return err
	}
	current, err := n.root(ctx, term, domain)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, raw) {
		return errStale
	}
	if s.engine != nil {
		s.engine.mu.Lock()
		s.engine.poisoned.Store(true)
		_ = s.engine.writer.Release(context.Background())
		s.engine.mu.Unlock()
	}
	s.engine = e
	n.sweep(e, pending)
	n.gc(e)
	ok = true
	return nil
}

func (n *Node) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	n.cancel()
	n.mu.Unlock()
	n.server.Stop()
	n.wg.Wait()
	var closeErr error
	if n.authority != nil {
		closeErr = n.authority.Close()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, s := range n.slots {
		s.mu.Lock()
		if s.engine != nil {
			s.engine.mu.Lock()
			_ = s.engine.writer.Release(context.Background())
			s.engine.poisoned.Store(true)
			s.engine.mu.Unlock()
		}
		s.mu.Unlock()
	}
	for _, p := range n.peers {
		_ = p.Close()
	}
	_ = n.listener.Close()
	return closeErr
}

type peerService interface {
	peer(context.Context, *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error)
}
type wireResponse struct {
	Response Response
	Error    string
	Code     int
}

func wireEncode(v any) (*wrapperspb.BytesValue, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(v)
	if b.Len() > maxFrame {
		return nil, errors.New("Blob state peer frame too large")
	}
	return wrapperspb.Bytes(b.Bytes()), err
}
func peerHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(wrapperspb.BytesValue)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(peerService).peer(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/vecdb.blobstate.v1.Peer/Execute"}, func(ctx context.Context, v any) (any, error) {
		return srv.(peerService).peer(ctx, v.(*wrapperspb.BytesValue))
	})
}
func (n *Node) peer(ctx context.Context, in *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
	if err := n.enter(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer n.wg.Done()
	var q Request
	if err := gob.NewDecoder(bytes.NewReader(in.Value)).Decode(&q); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if q.Op == "probe" {
		return wireEncode(wireResponse{Response: Response{Matched: q.ID == n.id}})
	}
	if n.authority != nil {
		out, err := n.managed(ctx, q, true)
		return encodeReply(out, err)
	}
	if q.ForwardTo.Owner != "" {
		return encodeReply(Response{}, errStale)
	}
	var out Response
	raw, err := n.storage.Root(ctx, q.Domain)
	if err == nil {
		var r Root
		r, err = parseRoot(raw)
		if err == nil {
			if r.Owner != n.id {
				err = errStale
			} else {
				var s *slot
				s, err = n.getSlot(q.Domain)
				if err == nil {
					if !s.mu.TryLock() {
						return wireEncode(wireResponse{Error: errRecovering.Error(), Code: 5})
					}
					e := s.engine
					s.mu.Unlock()
					if e == nil {
						err = errStale
					} else {
						e.mu.RLock()
						matches := bytes.Equal(e.raw, raw)
						e.mu.RUnlock()
						if !matches {
							err = errStale
						} else {
							out, err = n.perform(ctx, e, q)
						}
					}
				}
			}
		}
	}
	return encodeReply(out, err)
}

func encodeReply(out Response, err error) (*wrapperspb.BytesValue, error) {
	v := wireResponse{Response: out}
	if err != nil {
		v.Error = err.Error()
		switch {
		case errors.Is(err, errRecovering):
			v.Code = 5
		case errors.Is(err, ErrConflict):
			v.Code = 1
		case errors.Is(err, errStale):
			v.Code = 2
		case errors.Is(err, ErrUnavailable):
			v.Code = 4
		default:
			v.Code = 3
		}
	}
	return wireEncode(v)
}
func (n *Node) remote(ctx context.Context, address string, q Request) (Response, error) {
	n.mu.Lock()
	p := n.peers[address]
	if p == nil {
		var err error
		p, err = grpc.Dial(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxFrame+1024), grpc.MaxCallSendMsgSize(maxFrame+1024)))
		if err != nil {
			n.mu.Unlock()
			return Response{}, err
		}
		n.peers[address] = p
	}
	n.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, n.peerTimeout)
	defer cancel()
	in, err := wireEncode(q)
	if err != nil {
		return Response{}, err
	}
	out := new(wrapperspb.BytesValue)
	if err = p.Invoke(ctx, "/vecdb.blobstate.v1.Peer/Execute", in, out); err != nil {
		return Response{}, err
	}
	var v wireResponse
	if err = gob.NewDecoder(bytes.NewReader(out.Value)).Decode(&v); err != nil {
		return Response{}, err
	}
	switch v.Code {
	case 0:
		return v.Response, nil
	case 1:
		return v.Response, ErrConflict
	case 2:
		return v.Response, errStale
	case 4:
		return v.Response, fmt.Errorf("%w: %s", ErrUnavailable, v.Error)
	case 5:
		return v.Response, errRecovering
	default:
		return v.Response, errors.New(v.Error)
	}
}
func unreachable(err error) bool {
	return errors.Is(err, ErrUnavailable) || status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded
}
