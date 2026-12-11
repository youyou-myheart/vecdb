package vector

import "time"

// FStoreOptions selects an existing ordinary Pool. Its Space must have chunks
// at least WriteBlockBytes bytes long. Metadata and object data use this Pool.
type FStoreOptions struct {
	Master, Pool, Bucket string
	Timeout              time.Duration
	WriteBlockBytes      int
}
