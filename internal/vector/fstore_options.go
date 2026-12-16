package vector

import "time"

// FStoreOptions selects an existing ordinary Pool. Its Space must have chunks
// at least WriteBlockBytes bytes long. Metadata and object data use this Pool.
type FStoreOptions struct {
	Master, Pool, Bucket string
	// FHAVoters enables one FHA journal directory per Pool. Bootstrap is
	// for initial provisioning only. Adopt requires all old writers offline.
	FHAVoters              string
	FHABootstrap, FHAAdopt bool
	Timeout                time.Duration
	WriteBlockBytes        int
	// Internal vecdb peer endpoint. Multi-host deployments must advertise a
	// reachable address; the default loopback listener is for local processes.
	JournalListen, JournalAdvertise             string
	JournalSegmentBytes, JournalCheckpointBytes uint64
	// PartitionDomains gives each data/index partition in a standalone
	// PartitionedService its own independent blobstate domain and FStore Blob
	// writer, enabling horizontal multi-partition write scaling.
	PartitionDomains bool
	// MutationGroupRecords and MutationGroupBytes tune local group-commit
	// coalescing bounds (defaults: 32 records, 2 MiB; max: 1024 records, 16 MiB).
	MutationGroupRecords int
	MutationGroupBytes   int
}
