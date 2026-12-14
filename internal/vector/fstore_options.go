package vector

import "time"

// FStoreOptions selects an existing ordinary Pool. Its Space must have chunks
// at least WriteBlockBytes bytes long. Metadata and object data use this Pool.
type FStoreOptions struct {
	Master, Pool, Bucket string
	Timeout              time.Duration
	WriteBlockBytes      int
	// Internal vecdb peer endpoint. Multi-host deployments must advertise a
	// reachable address; the default loopback listener is for local processes.
	JournalListen, JournalAdvertise             string
	JournalSegmentBytes, JournalCheckpointBytes uint64
}
