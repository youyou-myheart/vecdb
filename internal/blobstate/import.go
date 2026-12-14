package blobstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"

	"github.com/google/uuid"
)

func ValidRoot(raw []byte) bool {
	_, err := parseRoot(raw)
	return len(raw) > 0 && err == nil
}

func hashRow(h hash.Hash, key string, value []byte) {
	for _, p := range [][]byte{[]byte(key), value} {
		var size [8]byte
		binary.LittleEndian.PutUint64(size[:], uint64(len(p)))
		h.Write(size[:])
		h.Write(p)
	}
}

// Import publishes a verified, sealed initial checkpoint for an offline
// domain. The caller must fence legacy writers and compare the source stamp
// and absent root when publishing. A failed CAS never replaces another root.
func (n *Node) Import(ctx context.Context, domain string, scan func(func(Row) error) error, publish func([]byte) (bool, error)) error {
	if err := n.enter(); err != nil {
		return err
	}
	defer n.wg.Done()
	if domain == "" || len(domain) > 4096 {
		return errors.New("invalid import domain")
	}
	snap, _, err := n.initialized(ctx, Term{}, domain, "checkpoint", frame{Kind: 1})
	if err != nil {
		return err
	}
	defer snap.Release(context.Background())
	resolved, discard := true, true
	defer func() {
		if resolved {
			snap.finish(discard)
		}
	}()
	batch := frame{Kind: 4}
	size := 0
	flush := func() error {
		if len(batch.Mutations) == 0 {
			return nil
		}
		raw, err := encode(batch)
		if err != nil {
			return err
		}
		batch = frame{Kind: 4}
		size = 0
		return snap.Append(ctx, raw)
	}
	digest := sha256.New()
	last := ""
	if err = scan(func(row Row) error {
		if row.Key <= last {
			return errors.New("import requires strictly increasing, nonempty keys")
		}
		last = row.Key
		hashRow(digest, row.Key, row.Value)
		batch.Mutations = append(batch.Mutations, Mutation{Key: row.Key, Value: bytes.Clone(row.Value)})
		size += len(row.Key) + len(row.Value)
		if size >= 256<<10 {
			return flush()
		}
		return nil
	}); err != nil {
		return err
	}
	if err = flush(); err != nil {
		return err
	}
	end, err := encode(frame{Kind: 5})
	if err != nil {
		return err
	}
	if err = snap.Append(ctx, end); err != nil {
		return err
	}
	if err = snap.Close(ctx); err != nil {
		return err
	}
	root, _, err := n.initialized(ctx, Term{}, domain, "journal", frame{Kind: 1, Snapshot: snap.ID()})
	if err != nil {
		return err
	}
	defer root.Release(context.Background())
	defer func() {
		if resolved {
			root.finish(discard)
		}
	}()
	if err = root.Close(ctx); err != nil {
		return err
	}
	// Exercise the same recovery path as the next process. Verify all
	// bytes against the source before making the root visible.
	check := &engine{state: newTree(), receipts: newReceipts(), live: map[uint64]bool{}, retired: map[uint64]bool{}}
	if err = n.recover(ctx, check, root.ID()); err != nil {
		return err
	}
	if !check.live[snap.ID()] || check.version != 0 || len(check.live) != 2 || len(check.retired) != 0 {
		return ErrCorrupt
	}
	restored := sha256.New()
	check.state.Ascend(func(v item) bool { hashRow(restored, v.key, v.value); return true })
	if !bytes.Equal(restored.Sum(nil), digest.Sum(nil)) {
		return ErrCorrupt
	}
	raw, err := json.Marshal(Root{Format: 1, Epoch: uuid.NewString(), Owner: n.id, Address: n.address, Blob: root.ID()})
	if err != nil {
		return err
	}
	resolved = false
	ok, err := publish(raw)
	if err != nil {
		return err
	}
	resolved, discard = true, !ok
	if !ok {
		return ErrConflict
	}
	return nil
}
