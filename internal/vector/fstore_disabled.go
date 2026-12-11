//go:build !fstore

package vector

import "errors"

func OpenFStore(FStoreOptions, string, int) (*Repository, *Objects, error) {
	return nil, nil, errors.New("FStore backend requires a Linux CGO build with -tags=fstore and libfstore_c")
}
