//go:build fstore

package vector

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

type MigrationReport struct {
	Domains, Rows, Published, Existing int
	Bytes                              uint64
}

type legacyDomain struct {
	route, prefix string
	group         *fstore.Group
	revision      uint64
	stamp         []byte
	rows          int
	bytes         uint64
	published     bool
}

// The cursor pins the first page's group revision. Also pin the first page
// of each subsequent pass to the revision observed during preflight.
func (d *legacyDomain) scan(ctx context.Context, preflight bool, visit func(blobstate.Row) error) error {
	q := fstore.Request{Op: fstore.Scan, Limit: 128, ExpectedRevision: !preflight, Revision: d.revision}
	for {
		v, err := d.group.Do(ctx, q)
		if err != nil {
			return err
		}
		if preflight && !q.ExpectedRevision {
			d.revision = v.GroupRevision
			q.ExpectedRevision, q.Revision = true, v.GroupRevision
		}
		for _, entry := range v.Entries {
			if bytes.Equal(entry.Key, fstoreRootKey) {
				if !preflight || !blobstate.ValidRoot(entry.Value) {
					return errors.New("invalid or newly published Blob state root")
				}
				d.published = true
				return nil
			}
			if bytes.Equal(entry.Key, fstoreStamp) {
				if d.prefix == "" || len(entry.Value) == 0 {
					return errors.New("invalid legacy transaction stamp")
				}
				d.stamp = bytes.Clone(entry.Value)
				continue
			}
			key := string(entry.Key)
			if d.prefix == "" {
				if !strings.HasPrefix(key, "objects/") && !strings.HasPrefix(key, "gc/") && !strings.HasPrefix(key, "closed/") {
					return errors.New("unknown legacy bucket key")
				}
			} else if !strings.HasPrefix(key, d.prefix) {
				return errors.New("legacy key outside route")
			}
			if preflight {
				d.rows++
				d.bytes += uint64(len(entry.Key) + len(entry.Value))
			}
			if err = visit(blobstate.Row{Key: key, Value: entry.Value}); err != nil {
				return err
			}
		}
		if !v.More {
			break
		}
		if len(v.Cursor) == 0 {
			return errors.New("missing legacy scan cursor")
		}
		q.Cursor = v.Cursor
	}
	if d.prefix != "" && d.rows > 0 && d.stamp == nil {
		return errors.New("missing legacy transaction stamp")
	}
	return nil
}

func (d *legacyDomain) install(ctx context.Context, raw []byte) (bool, error) {
	// A bucket has no legacy transaction stamp. This revision check detects
	// changes during the copy. Bucket writers must remain stopped through CAS.
	if _, err := d.group.Do(ctx, fstore.Request{Op: fstore.Scan, Limit: 1, ExpectedRevision: true, Revision: d.revision}); err != nil {
		return false, err
	}
	absent := false
	checks := []fstore.Compare{{Key: fstoreRootKey, Exists: &absent}}
	if d.stamp != nil {
		checks = append(checks, fstore.Compare{Key: fstoreStamp, CompareValue: true, Value: d.stamp})
	}
	result, err := d.group.ConditionalWrite(ctx, uuid.NewString(), checks, []fstore.Mutation{{Key: fstoreRootKey, Value: raw}}, nil)
	return result.Matched, err
}

// MigrateFStore requires all processes using this namespace and bucket to
// be stopped. It leaves old keys untouched. Rerunning after interruption
// skips installed domains and publishes the namespace only at the end.
func MigrateFStore(ctx context.Context, o FStoreOptions, namespace string, apply bool) (MigrationReport, error) {
	var report MigrationReport
	if o.WriteBlockBytes == 0 {
		o.WriteBlockBytes = 65536
	}
	if namespace == "" || o.Bucket == "" || o.Pool == "" || o.Master == "" || o.WriteBlockBytes < 1 || o.WriteBlockBytes > 8<<20 {
		return report, errors.New("require master, pool, bucket, namespace and a valid block size")
	}
	c, err := fstore.Open(fstore.Options{Master: o.Master, Pool: o.Pool, Timeout: o.Timeout})
	if err != nil {
		return report, err
	}
	defer c.Close()
	domain := func(route, prefix string) *legacyDomain {
		return &legacyDomain{route: route, prefix: prefix, group: c.Group([]byte(route))}
	}
	prefix := "vector-v0/" + hex.EncodeToString([]byte(namespace)) + "/"
	root := domain("vecdb-txn-v1/"+prefix, prefix)
	collections := map[string]bool{}
	schema := false
	err = root.scan(ctx, true, func(row blobstate.Row) error {
		key := strings.TrimPrefix(row.Key, prefix)
		switch {
		case key == "schema":
			schema = len(row.Value) > 0
		case strings.HasPrefix(key, "tenants/"):
			return errors.New("tenant data in legacy namespace group")
		case strings.HasPrefix(key, "catalog/collections/") || strings.HasPrefix(key, "catalog/gc/"):
			var col Collection
			if json.Unmarshal(row.Value, &col) != nil || !validCatalogName(col.TenantID) || col.CollectionID == "" || strings.Contains(col.CollectionID, "/") ||
				col.NamespacePrefix != "tenants/"+col.TenantID+"/"+col.CollectionID+"/" ||
				(key != "catalog/collections/"+col.TenantID+"/"+col.Name && key != "catalog/gc/"+col.CollectionID) {
				return errors.New("invalid legacy collection reference")
			}
			collections[col.NamespacePrefix] = true
		}
		return nil
	})
	if err != nil {
		return report, err
	}
	if root.published {
		report.Existing = 1
		return report, nil
	}
	if !schema {
		return report, errors.New("legacy namespace schema not found")
	}
	var names []string
	for name := range collections {
		names = append(names, name)
	}
	sort.Strings(names)
	var plan []*legacyDomain
	for _, name := range names {
		plan = append(plan, domain(root.route+name, prefix+name))
	}
	plan = append(plan, domain("vecdb-objects-v1/"+o.Bucket, ""), root)
	for _, d := range plan {
		if d != root {
			if err = d.scan(ctx, true, func(blobstate.Row) error { return nil }); err != nil {
				return report, fmt.Errorf("preflight %q: %w", d.route, err)
			}
		}
		if d.published {
			report.Existing++
			continue
		}
		if d.rows > 0 {
			report.Domains++
			report.Rows += d.rows
			report.Bytes += d.bytes
		}
	}
	if !apply {
		return report, nil
	}
	n, err := blobstate.Open(&fstoreJournalStorage{client: c, block: o.WriteBlockBytes}, blobstate.Options{})
	if err != nil {
		return report, err
	}
	defer n.Close()
	for _, d := range plan {
		if d.published || d.rows == 0 {
			continue
		}
		err = n.Import(ctx, d.route, func(visit func(blobstate.Row) error) error { return d.scan(ctx, false, visit) }, func(raw []byte) (bool, error) { return d.install(ctx, raw) })
		if err != nil {
			return report, fmt.Errorf("import %q: %w", d.route, err)
		}
		report.Published++
	}
	return report, nil
}
