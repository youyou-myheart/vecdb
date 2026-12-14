//go:build fstore && fha

package vector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	"github.com/youyou-myheart/FStore/bindings/go/fha"
)

// One small directory per ordinary Pool. No mutation, receipt, vector, WAL
// frame or snapshot payload is representable in this command schema.
type directoryOwner struct {
	Instance string
	Term     blobstate.Term
}

type directoryEntry struct {
	Owner  directoryOwner
	Domain string          `json:",omitempty"`
	Root   *blobstate.Root `json:",omitempty"`
}

type directoryImage struct {
	Version int
	Owner   directoryOwner
	Roots   map[string]blobstate.Root
}

// Only the pinned FHA owner accesses image. A follower may use hint for
// forwarding only. The receiving owner always checks its own read lease.
type directoryFSM struct {
	image directoryImage
	hint  atomic.Pointer[directoryOwner]
}

func validOwner(o directoryOwner) bool {
	return o.Instance != "" && o.Term.Owner != "" && o.Term.Address != ""
}

func validDirectoryRoot(r blobstate.Root) bool {
	return r.Format == 1 && r.Blob != 0 && r.Epoch != "" && r.Owner != "" && r.Address != ""
}

func (f *directoryFSM) Apply(_ uint64, raw []byte) error {
	var cmd directoryEntry
	if json.Unmarshal(raw, &cmd) != nil || !validOwner(cmd.Owner) {
		return blobstate.ErrCorrupt
	}
	if cmd.Root == nil {
		old, next := f.image.Owner, cmd.Owner
		if cmd.Domain != "" || (old.Instance != "" && (old.Instance != next.Instance ||
			next.Term.ConfigEpoch < old.Term.ConfigEpoch ||
			(next.Term.ConfigEpoch == old.Term.ConfigEpoch && next.Term.Slot <= old.Term.Slot))) {
			return blobstate.ErrCorrupt
		}
		f.image.Owner = next
		f.hint.Store(&next)
		return nil
	}
	r := *cmd.Root
	if cmd.Owner != f.image.Owner || len(cmd.Domain) == 0 || len(cmd.Domain) > 4096 || !validDirectoryRoot(r) ||
		r.Owner != cmd.Owner.Term.Owner || r.Address != cmd.Owner.Term.Address {
		return blobstate.ErrCorrupt
	}
	f.image.Roots[cmd.Domain] = r
	return nil
}

func (f *directoryFSM) Snapshot(_ uint64) ([]byte, error) {
	// encoding/json sorts string map keys, so replicas produce identical bytes.
	return json.Marshal(f.image)
}

func (f *directoryFSM) Restore(lsn uint64, raw []byte) error {
	image := directoryImage{Version: 1, Roots: make(map[string]blobstate.Root)}
	if lsn != 0 || len(raw) != 0 {
		if json.Unmarshal(raw, &image) != nil || image.Version != 1 || image.Roots == nil || !validOwner(image.Owner) {
			return blobstate.ErrCorrupt
		}
		for key, root := range image.Roots {
			if key == "" || len(key) > 4096 || !validDirectoryRoot(root) {
				return blobstate.ErrCorrupt
			}
		}
	}
	f.image = image
	owner := image.Owner
	f.hint.Store(&owner)
	return nil
}

type fhaDirectory struct {
	options          fha.Options
	bootstrap, adopt bool
	storage          *fstoreJournalStorage
	machine          directoryFSM
	group            *fha.Group
	address          string
	stop             chan struct{}
	done             chan struct{}
}

func newJournalAuthority(o FStoreOptions, storage *fstoreJournalStorage) (blobstate.Authority, error) {
	if o.FHAVoters == "" && !o.FHABootstrap && !o.FHAAdopt {
		return nil, nil
	}
	voters := strings.Split(o.FHAVoters, ",")
	if len(voters) != 5 || o.Pool == "" {
		return nil, errors.New("FStore FHA requires a Pool and five FServer voters")
	}
	d := &fhaDirectory{storage: storage, bootstrap: o.FHABootstrap, adopt: o.FHAAdopt, stop: make(chan struct{}), done: make(chan struct{})}
	pool := sha256.Sum256([]byte(o.Pool))
	d.options.Group = "vecdb-journal-v1-" + hex.EncodeToString(pool[:])
	d.options.Master, d.options.Provision = o.Master, o.FHABootstrap
	d.options.AutoElection = true
	for i, v := range voters {
		d.options.Voters[i] = strings.TrimSpace(v)
	}
	return d, nil
}

func (d *fhaDirectory) Start(id, address string) error {
	d.options.NodeID, d.address = id, address
	if err := d.machine.Restore(0, nil); err != nil {
		return err
	}
	g, err := fha.Open(d.options, &d.machine)
	if err != nil {
		return err
	}
	d.group = g
	if d.bootstrap {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err = g.Bootstrap(ctx); err == nil {
			err = g.Campaign(ctx)
		}
		if err != nil {
			_ = g.Close()
			return fmt.Errorf("provision journal FHA group: %w", err)
		}
	}
	go d.maintain()
	return nil
}

func (d *fhaDirectory) Close() error {
	close(d.stop)
	<-d.done
	return d.group.Close()
}

func (d *fhaDirectory) submit(ctx context.Context, entry directoryEntry) error {
	cmd, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	t := entry.Owner.Term
	ch := d.group.ProposeInTermAsync(ctx, fha.Term{ConfigEpoch: t.ConfigEpoch, Slot: t.Slot}, cmd)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case result := <-ch:
		return result.Err
	}
}

func (d *fhaDirectory) localTerm(s fha.Term) blobstate.Term {
	return blobstate.Term{Owner: d.options.NodeID, Address: d.address, ConfigEpoch: s.ConfigEpoch, Slot: s.Slot}
}

// Publish the owner independently of traffic. Otherwise a new leader with no
// local requests could remain undiscoverable to all forwarding peers.
func (d *fhaDirectory) maintain() {
	defer close(d.done)
	timer := time.NewTicker(50 * time.Millisecond)
	defer timer.Stop()
	ctx := context.Background()
	var lastCheckpoint uint64
	var retry time.Time
	for {
		select {
		case <-d.stop:
			return
		case <-timer.C:
		}
		s, err := d.group.Status(ctx)
		if err != nil || !s.Leader || !s.Readable {
			continue
		}
		owner := *d.machine.hint.Load()
		if term := d.localTerm(fha.Term{ConfigEpoch: s.ConfigEpoch, Slot: s.Slot}); owner.Term != term {
			owner.Term = term
			if owner.Instance == "" {
				owner.Instance = uuid.NewString()
			}
			if err := d.submit(ctx, directoryEntry{Owner: owner}); err != nil {
				log.Printf("journal FHA owner publication: %v", err)
			}
			continue
		}
		// Only directory changes count. Ordinary writes do not advance this LSN.
		if s.AppliedLSN >= max(s.CheckpointLSN, lastCheckpoint)+512 && time.Now().After(retry) {
			if err := d.group.Checkpoint(ctx); err != nil {
				retry = time.Now().Add(30 * time.Second)
				log.Printf("journal FHA checkpoint: %v", err)
			} else {
				lastCheckpoint = s.AppliedLSN
			}
		}
	}
}

func (d *fhaDirectory) Current(ctx context.Context) (blobstate.Term, error) {
	term, err := d.group.ReadTerm(ctx)
	hint := d.machine.hint.Load().Term
	switch {
	case err == nil:
		if hint == d.localTerm(term) {
			return hint, nil
		}
	case errors.Is(err, fha.ErrNotLeader):
		if hint.Owner != d.options.NodeID {
			return hint, nil
		}
	case !errors.Is(err, fha.ErrNoLease):
		return blobstate.Term{}, err
	}
	return blobstate.Term{}, nil
}

// A one-time binding prevents an older KV writer or a newly bootstrapped
// directory from treating an existing domain as empty. The previous pointer
// stays available if the first leader fails before publishing the FHA root.
type fhaBinding struct {
	Directory string `json:"fha_directory"`
	Previous  []byte `json:"previous,omitempty"`
}

func (d *fhaDirectory) bind(ctx context.Context, domain, instance string) ([]byte, error) {
	raw, err := d.storage.Root(ctx, domain)
	if err != nil {
		return nil, err
	}
	var b fhaBinding
	if len(raw) > 0 {
		if json.Unmarshal(raw, &b) != nil {
			return nil, blobstate.ErrCorrupt
		}
		if b.Directory != "" {
			if b.Directory != instance {
				return nil, errors.New("Blob domain bound to another FHA directory")
			}
			if len(b.Previous) > 0 && !blobstate.ValidRoot(b.Previous) {
				return nil, blobstate.ErrCorrupt
			}
			return b.Previous, nil
		}
		if !blobstate.ValidRoot(raw) {
			return nil, blobstate.ErrCorrupt
		}
		if !d.adopt {
			return nil, errors.New("existing Blob domain requires offline FSTORE_FHA_ADOPT")
		}
	}
	next, _ := json.Marshal(fhaBinding{Directory: instance, Previous: raw})
	matched, err := d.storage.CAS(ctx, domain, raw, next, uuid.NewString())
	if err != nil {
		return nil, err
	}
	if !matched {
		return nil, blobstate.ErrConflict
	}
	return raw, nil
}

func (d *fhaDirectory) Root(ctx context.Context, term blobstate.Term, domain string) ([]byte, error) {
	owner := *d.machine.hint.Load()
	if term.Owner != d.options.NodeID || term != owner.Term {
		return nil, ErrFenced
	}
	raw, err := d.group.Read(ctx, func() ([]byte, error) {
		if owner != d.machine.image.Owner {
			return nil, ErrFenced
		}
		root, ok := d.machine.image.Roots[domain]
		if !ok {
			return nil, nil
		}
		return json.Marshal(root)
	})
	if err != nil || len(raw) > 0 {
		return raw, err
	}
	return d.bind(ctx, domain, owner.Instance)
}

// The only writers of a given domain are acquire (under slot.mu) and
// checkpoint (under engine.mu). A term change fences both at admission.
func (d *fhaDirectory) Publish(ctx context.Context, term blobstate.Term, domain string, previous, next []byte) (bool, error) {
	var root blobstate.Root
	if json.Unmarshal(next, &root) != nil || !validDirectoryRoot(root) || root.Owner != term.Owner || root.Address != term.Address {
		return false, blobstate.ErrCorrupt
	}
	old, err := d.Root(ctx, term, domain)
	if err != nil || !bytes.Equal(old, previous) {
		return false, err
	}
	owner := *d.machine.hint.Load()
	if owner.Term != term {
		return false, ErrFenced
	}
	err = d.submit(ctx, directoryEntry{Owner: owner, Domain: domain, Root: &root})
	return err == nil, err
}
