//go:build fstore && !fha

package vector

import (
	"errors"

	"example.com/vector-storage/internal/blobstate"
)

func newJournalAuthority(o FStoreOptions, _ *fstoreJournalStorage) (blobstate.Authority, error) {
	if o.FHAVoters != "" || o.FHABootstrap || o.FHAAdopt {
		return nil, errors.New("FStore FHA requires a build with -tags='fstore fha'")
	}
	return nil, nil
}
