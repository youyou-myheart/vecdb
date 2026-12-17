package main

import (
	"context"
	"encoding/json"
	"errors"
	"example.com/vector-storage/internal/rpcserver"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"example.com/vector-storage/internal/vector"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

type runningService interface {
	recordAPI
	searchAPI
	MaybeRebuild(context.Context) error
}

func main() {
	token := os.Getenv("API_TOKEN")
	if len(token) < 16 {
		log.Fatal("API_TOKEN must be set and contain at least 16 characters")
	}
	dim, e := strconv.Atoi(env("DIMENSION", "3"))
	if e != nil || dim < 1 || dim > 4096 {
		log.Fatal("invalid DIMENSION")
	}
	indexPolicy, err := indexPolicyFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	clusterMode := env("CLUSTER_MODE", "0") == "1"
	dataBackend := os.Getenv("DATA_BACKEND")
	if dataBackend != "" && dataBackend != "txn" && dataBackend != "raw" {
		log.Fatal("DATA_BACKEND must be txn or raw")
	}
	if dataBackend == "raw" && (!clusterMode || os.Getenv("CLUSTER_ROUTING_FILE") == "") {
		log.Fatal("DATA_BACKEND=raw requires CLUSTER_MODE=1 and CLUSTER_ROUTING_FILE")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var repo *vector.Repository
	var objects *vector.Objects
	switch env("STORAGE_BACKEND", "tikv") {
	case "tikv":
		repo, e = vector.NewRepository(strings.Split(env("PD_ENDPOINTS", "127.0.0.1:12379"), ","), env("NAMESPACE", "demo/default"), dim)
		if e == nil {
			objects, e = vector.NewObjects(env("S3_ENDPOINT", "127.0.0.1:18333"), env("S3_ACCESS_KEY", "poc-access"), env("S3_SECRET_KEY", "poc-secret-local-only"), env("S3_BUCKET", "vector-index-poc"))
		}
	case "fstore":
		if dataBackend == "raw" {
			log.Fatal("FStore requires DATA_BACKEND=txn")
		}
		block, err := strconv.Atoi(env("FSTORE_WRITE_BLOCK_BYTES", "65536"))
		if err != nil {
			log.Fatal(err)
		}
		bootstrap, err := strconv.ParseBool(env("FSTORE_FHA_BOOTSTRAP", "false"))
		if err != nil {
			log.Fatal(err)
		}
		adopt, err := strconv.ParseBool(env("FSTORE_FHA_ADOPT", "false"))
		if err != nil {
			log.Fatal(err)
		}
		partDomains, err := strconv.ParseBool(env("FSTORE_PARTITION_DOMAINS", "false"))
		if err != nil {
			log.Fatal(err)
		}
		groupRecords, err := strconv.Atoi(env("VECDB_MUTATION_GROUP_RECORDS", "0"))
		if err != nil {
			log.Fatal(err)
		}
		groupBytes, err := strconv.Atoi(env("VECDB_MUTATION_GROUP_BYTES", "0"))
		if err != nil {
			log.Fatal(err)
		}
		repo, objects, e = vector.OpenFStore(vector.FStoreOptions{
			FHAVoters: os.Getenv("FSTORE_FHA_VOTERS"), FHABootstrap: bootstrap, FHAAdopt: adopt,
			Master: os.Getenv("FSTORE_MASTER"), Pool: os.Getenv("FSTORE_POOL"),
			Bucket: env("FSTORE_BUCKET", "vector-index-poc"), WriteBlockBytes: block,
			JournalListen: os.Getenv("FSTORE_JOURNAL_LISTEN"), JournalAdvertise: os.Getenv("FSTORE_JOURNAL_ADVERTISE"),
			PartitionDomains: partDomains, MutationGroupRecords: groupRecords, MutationGroupBytes: groupBytes,
		}, env("NAMESPACE", "demo/default"), dim)
	default:
		log.Fatal("STORAGE_BACKEND must be tikv or fstore")
	}
	if e != nil {
		log.Fatal(e)
	}
	defer repo.Close()
	partitions, e := strconv.Atoi(env("PARTITIONS", "1"))
	if e != nil {
		log.Fatal("invalid PARTITIONS")
	}
	var service runningService
	var cluster *vector.ClusterService
	var partSvc *vector.PartitionedService
	storageBackend := env("STORAGE_BACKEND", "tikv")
	startedAt := time.Now()
	groupRecordsInit, _ := strconv.Atoi(env("VECDB_MUTATION_GROUP_RECORDS", "0"))
	groupBytesInit, _ := strconv.Atoi(env("VECDB_MUTATION_GROUP_BYTES", "0"))
	slowQueryMS, _ := strconv.ParseInt(env("SLOW_QUERY_MS", "0"), 10, 64)
	slowWriteMS, _ := strconv.ParseInt(env("SLOW_WRITE_MS", "0"), 10, 64)
	syncIntervalInit, _ := strconv.ParseInt(env("SYNC_INTERVAL_MS", "500"), 10, 64)
	runtimeCtrl := vector.NewRuntimeController(vector.RuntimeConfig{
		ReadOnly:             env("READ_ONLY", "false") == "true" || env("READ_ONLY", "0") == "1",
		SlowQueryMS:          slowQueryMS,
		SlowWriteMS:          slowWriteMS,
		MutationGroupRecords: groupRecordsInit,
		MutationGroupBytes:   groupBytesInit,
		SyncIntervalMS:       syncIntervalInit,
	}, func(maxRecords, maxBytes int) {
		repo.SetMutationGroupLimits(maxRecords, maxBytes)
	})
	auditLog, auditErr := vector.NewAuditLogger(1000, os.Getenv("AUDIT_LOG_FILE"))
	if auditErr != nil {
		log.Fatal(auditErr)
	}
	defer auditLog.Close()
	grpcAddr := os.Getenv("GRPC_LISTEN_ADDR")
	routedWorker := clusterMode && os.Getenv("CLUSTER_ROUTING_FILE") != "" && slices.ContainsFunc(strings.Split(env("ROLES", "master,gateway,worker"), ","), func(role string) bool { return strings.TrimSpace(role) == vector.RoleWorker })
	if routedWorker && grpcAddr == "" {
		host, _, err := net.SplitHostPort(env("LISTEN_ADDR", "127.0.0.1:18090"))
		if err != nil {
			log.Fatal(err)
		}
		grpcAddr = net.JoinHostPort(host, "0")
	}
	var listener net.Listener
	var writeEndpoint string
	if grpcAddr != "" {
		listener, e = net.Listen("tcp", grpcAddr)
		if e != nil {
			log.Fatal(e)
		}
		defer listener.Close()
		if routedWorker {
			u, err := url.Parse(os.Getenv("ADVERTISE_URL"))
			if err != nil {
				log.Fatal(err)
			}
			writeEndpoint = env("GRPC_ADVERTISE_ADDR", net.JoinHostPort(u.Hostname(), strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)))
		}
	}
	if clusterMode {
		ttl, err := time.ParseDuration(env("LEASE_TTL", "9s"))
		if err != nil {
			log.Fatal(err)
		}
		replicas, err := strconv.Atoi(env("REPLICAS", "1"))
		if err != nil {
			log.Fatal(err)
		}
		capacity, err := strconv.ParseFloat(env("WORKER_CAPACITY", "1"), 64)
		if err != nil {
			log.Fatal(err)
		}
		memoryBudget, err := strconv.ParseUint(env("WORKER_MEMORY_BUDGET_BYTES", "0"), 10, 64)
		if err != nil {
			log.Fatal(err)
		}
		cooldown, err := time.ParseDuration(env("BALANCE_COOLDOWN", "10s"))
		if err != nil {
			log.Fatal(err)
		}
		checkpointBytes, err := strconv.ParseUint(env("GRAPH_CHECKPOINT_BYTES", "30000000"), 10, 64)
		if err != nil || checkpointBytes == 0 {
			log.Fatal("invalid GRAPH_CHECKPOINT_BYTES")
		}
		checkpointAge, err := time.ParseDuration(env("GRAPH_CHECKPOINT_AGE", "3m"))
		if err != nil {
			log.Fatal("invalid GRAPH_CHECKPOINT_AGE")
		}
		var routing *vector.ClusterRouting
		if path := os.Getenv("CLUSTER_ROUTING_FILE"); path != "" {
			raw, err := os.ReadFile(path)
			if err != nil {
				log.Fatal(err)
			}
			routing = &vector.ClusterRouting{}
			if err = json.Unmarshal(raw, routing); err != nil {
				log.Fatal(err)
			}
		}
		cluster, e = vector.OpenClusterService(ctx, repo, objects, partitions, vector.ClusterConfig{IndexPolicy: indexPolicy, WriteEndpoint: writeEndpoint, GraphCheckpointBytes: checkpointBytes, GraphCheckpointAge: checkpointAge, Routing: routing, DataBackend: dataBackend, ConsumerRetention: os.Getenv("CONSUMER_RETENTION") == "1", IndexReplication: env("INDEX_REPLICATION", "independent"), HostID: os.Getenv("HOST_ID"), Zone: os.Getenv("ZONE"), FailureDomain: env("REPLICA_FAILURE_DOMAIN", "node"), MemoryBudgetBytes: memoryBudget, Scheduler: env("SCHEDULER", "hash"), Capacity: capacity, BalanceCooldown: cooldown, Replicas: replicas, NodeID: os.Getenv("NODE_ID"), AdvertiseURL: os.Getenv("ADVERTISE_URL"), Token: os.Getenv("CLUSTER_TOKEN"), LeaseTTL: ttl, Roles: env("ROLES", "master,gateway,worker")})
		if e == nil {
			service = cluster
			defer cluster.Close()
		}
	} else {
		partSvc, e = vector.OpenPartitionedServiceWithIndexPolicy(ctx, repo, objects, partitions, indexPolicy)
		if e == nil {
			partSvc.SetRuntimeController(runtimeCtrl)
			service = partSvc
		}
	}
	if e != nil {
		log.Fatal(e)
	}
	if cluster != nil {
		cluster.SetRuntimeController(runtimeCtrl)
	}
	// Routed replicas start an ownership-scoped event consumer when loaded.
	// Legacy pull-based indexes still use the periodic synchronization loop.
	if cluster == nil || !cluster.EventDrivenIndexing() {
		go func() {
			for {
				interval := time.Duration(runtimeCtrl.SyncIntervalMS()) * time.Millisecond
				timer := time.NewTimer(interval)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
					c, cancel := context.WithTimeout(ctx, 10*time.Second)
					var e error
					if cluster != nil {
						e = cluster.SyncOwned(c)
					} else {
						e = service.Sync(c)
					}
					cancel()
					if e != nil {
						log.Printf("index sync failed: %v", e)
					}
				}
			}
		}()
	}
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c, done := context.WithTimeout(ctx, 2*time.Minute)
				err := service.MaybeRebuild(c)
				done()
				if err != nil && !errors.Is(err, vector.ErrConflict) {
					log.Printf("index rebuild failed: %v", err)
				}
			}
		}
	}()
	adminCfg := &adminControlConfig{
		Namespace:        env("NAMESPACE", "demo/default"),
		StorageBackend:   storageBackend,
		Runtime:          runtimeCtrl,
		Audit:            auditLog,
		FStoreMasterHTTP: os.Getenv("FSTORE_MASTER_ADMIN"),
		FStoreAdminToken: os.Getenv("FSTORE_ADMIN_TOKEN"),
		StartedAt:        startedAt,
	}
	var handler http.Handler = newHandlerWithAdmin(service, service, dim, token, env("NAMESPACE", "demo/default"), adminCfg)
	mgr, mgrErr := vector.NewCollectionManager(repo, objects, nil)
	if mgrErr != nil {
		log.Fatal(mgrErr)
	}
	defer mgr.Close()
	if err := mgr.Load(ctx); err != nil {
		log.Fatalf("multi-tenant recovery failed: %v", err)
	}
	handler = newMultiTenantHandler(handler, mgr, token)
	if cluster != nil {
		handler = cluster.WrapHandler(handler)
	}
	var rpcDone chan struct{}
	if listener != nil {
		backend, ok := service.(rpcserver.Backend)
		if !ok {
			log.Fatal("service does not support gRPC")
		}
		var options []grpc.ServerOption
		cert, key := os.Getenv("GRPC_TLS_CERT"), os.Getenv("GRPC_TLS_KEY")
		if cert != "" || key != "" {
			creds, err := credentials.NewServerTLSFromFile(cert, key)
			if err != nil {
				log.Fatal(err)
			}
			options = append(options, grpc.Creds(creds))
		}
		rpc := rpcserver.NewWithCollections(backend, mgr, token, env("NAMESPACE", "demo/default"), cluster == nil || cluster.HasRole(vector.RoleGateway), options...)
		defer rpc.Stop()
		go func() {
			if err := rpc.Serve(listener); err != nil {
				log.Printf("gRPC stopped: %v", err)
				cancel()
			}
		}()
		rpcDone = make(chan struct{})
		go func() {
			defer close(rpcDone)
			<-ctx.Done()
			done := make(chan struct{})
			go func() { rpc.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				rpc.Stop()
			}
		}()
		log.Printf("gRPC listening on %s", listener.Addr())
	}
	server := &http.Server{Addr: env("LISTEN_ADDR", "127.0.0.1:18090"), Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: 60 * time.Second}
	httpDone := make(chan struct{})
	go func() {
		defer close(httpDone)
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(c)
	}()
	log.Printf("listening on %s; HNSW with exact fallback", server.Addr)
	if e = server.ListenAndServe(); e != nil && !errors.Is(e, http.ErrServerClosed) {
		cancel()
		log.Fatal(e)
	}
	// Wait for both graceful HTTP shutdown and gRPC GracefulStop to finish
	// draining in-flight requests before deferred closes run.
	<-httpDone
	if rpcDone != nil {
		<-rpcDone
	}
}
