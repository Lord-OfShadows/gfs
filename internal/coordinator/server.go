package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Lord-OfShadows/gfs/proto/gfspb"
)

const (
	maxPathLen          = 1024
	sha256Len           = 32
	heartbeatIntervalMs = 1000
	chunkDeleteTimeout  = 5 * time.Second
)

// Server is the gRPC face of the coordinator: it validates requests, calls
// Metadata, and converts between protobuf messages and Go types.
type Server struct {
	gfspb.UnimplementedCoordinatorServiceServer

	md           *Metadata
	chunkservers []string // static --chunkservers list; used until the first heartbeat
	registry     *Registry

	// dial opens a connection to a chunkserver. Tests replace it to use an
	// in-memory (bufconn) connection.
	dial func(addr string) (*grpc.ClientConn, error)
}

// NewServer returns a Server that stores metadata in md and places chunks on
// the given chunkserver addresses.
func NewServer(md *Metadata, chunkservers []string) *Server {
	return &Server{
		md:           md,
		chunkservers: chunkservers,
		registry:     NewRegistry(),
		dial: func(addr string) (*grpc.ClientConn, error) {
			return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		},
	}
}

// Registry returns the node registry, so main can run its sweeper.
func (s *Server) Registry() *Registry {
	return s.registry
}

// placementNodes returns the addresses new chunks may be placed on: the static
// list until any chunkserver has sent a heartbeat, the Healthy nodes after that.
func (s *Server) placementNodes() []string {
	if s.registry.Len() == 0 {
		return s.chunkservers
	}
	return s.registry.Healthy()
}

// CreateFile validates the request, registers a pending file, and returns
// where each chunk should be written.
func (s *Server) CreateFile(ctx context.Context, req *gfspb.CreateFileRequest) (*gfspb.CreateFileResponse, error) {
	if err := validatePath(req.GetPath()); err != nil {
		return nil, err
	}

	specs := make([]ChunkSpec, len(req.GetChunks()))
	var total int64
	for i, c := range req.GetChunks() {
		if c.GetLength() <= 0 {
			return nil, status.Errorf(codes.InvalidArgument, "chunk %d: length must be positive, got %d", i, c.GetLength())
		}
		if len(c.GetChecksum()) != sha256Len {
			return nil, status.Errorf(codes.InvalidArgument, "chunk %d: checksum must be %d bytes (SHA-256), got %d", i, sha256Len, len(c.GetChecksum()))
		}
		specs[i] = ChunkSpec{Length: c.GetLength(), Checksum: c.GetChecksum()}
		total += c.GetLength()
	}
	if total != req.GetSizeBytes() {
		return nil, status.Errorf(codes.InvalidArgument, "size_bytes is %d but chunk lengths add up to %d", req.GetSizeBytes(), total)
	}

	f, err := s.md.CreateFile(req.GetOperationId(), req.GetPath(), specs, s.placementNodes())
	if err != nil {
		return nil, toStatus(err)
	}

	resp := &gfspb.CreateFileResponse{FileId: f.ID}
	for _, c := range f.Chunks {
		resp.Chunks = append(resp.Chunks, toPlacement(c))
	}
	return resp, nil
}

// GetFileMetadata returns a visible file's chunks, in order, with where to read them.
func (s *Server) GetFileMetadata(ctx context.Context, req *gfspb.GetFileMetadataRequest) (*gfspb.GetFileMetadataResponse, error) {
	f, err := s.md.GetFile(req.GetPath())
	if err != nil {
		return nil, toStatus(err)
	}

	file := &gfspb.FileMetadata{
		Path:            f.Path,
		FileId:          f.ID,
		SizeBytes:       f.Size,
		CreatedAtUnixMs: f.CreatedAt.UnixMilli(),
		// Version stays 0: files are immutable and Metadata does not track versions yet.
	}
	for _, c := range f.Chunks {
		p := toPlacement(c)
		p.Replicas = s.orderReplicas(c.Assigned) // healthiest first
		file.Chunks = append(file.Chunks, p)
	}
	return &gfspb.GetFileMetadataResponse{File: file}, nil
}

// ListFiles returns visible files under a prefix, sorted by path.
func (s *Server) ListFiles(ctx context.Context, req *gfspb.ListFilesRequest) (*gfspb.ListFilesResponse, error) {
	resp := &gfspb.ListFilesResponse{}
	for _, f := range s.md.ListFiles(req.GetPrefix()) {
		resp.Files = append(resp.Files, &gfspb.FileSummary{
			Path:            f.Path,
			SizeBytes:       f.Size,
			CreatedAtUnixMs: f.CreatedAt.UnixMilli(),
		})
	}
	return resp, nil
}

// DeleteFile removes the file from the namespace, then asks chunkservers to
// delete its chunks. The metadata change is what counts: once it succeeds the
// file is gone for clients, so chunk cleanup failures are logged, not returned.
func (s *Server) DeleteFile(ctx context.Context, req *gfspb.DeleteFileRequest) (*gfspb.DeleteFileResponse, error) {
	// TODO: honor req.expected_version once Metadata tracks versions.
	chunks, err := s.md.DeleteFile(req.GetPath())
	if err != nil {
		return nil, toStatus(err)
	}

	// The metadata lock has been released by now, so slow chunkservers cannot
	// block other RPCs.
	s.deleteChunks(chunks)
	return &gfspb.DeleteFileResponse{}, nil
}

// deleteChunks makes a best-effort DeleteChunk call for every chunk on every
// address it was assigned to, including those whose copy was reported bad (a
// corrupted file may still be there). It opens one connection per chunkserver.
//
// TODO: chunks whose deletion fails become orphans on disk. Garbage
// collection (comparing chunkserver inventories with metadata) would clean them up.
func (s *Server) deleteChunks(chunks []*Chunk) {
	byAddr := map[string][]string{} // address -> chunk IDs
	for _, c := range chunks {
		for _, addr := range slices.Concat(c.Assigned, c.Bad) {
			byAddr[addr] = append(byAddr[addr], c.ID)
		}
	}

	for addr, ids := range byAddr {
		conn, err := s.dial(addr)
		if err != nil {
			slog.Warn("chunk cleanup: cannot connect", "addr", addr, "chunks", len(ids), "err", err)
			continue
		}
		cs := gfspb.NewChunkServerServiceClient(conn)
		for _, id := range ids {
			ctx, cancel := context.WithTimeout(context.Background(), chunkDeleteTimeout)
			_, err := cs.DeleteChunk(ctx, &gfspb.DeleteChunkRequest{ChunkId: id})
			cancel()
			if err != nil {
				slog.Warn("chunk cleanup: DeleteChunk failed", "addr", addr, "chunk_id", id, "err", err)
			}
		}
		conn.Close()
	}
}

// ReportChunk records that a chunkserver has stored a chunk.
func (s *Server) ReportChunk(ctx context.Context, req *gfspb.ReportChunkRequest) (*gfspb.ReportChunkResponse, error) {
	if req.GetNodeId() == "" || req.GetChunk().GetChunkId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and chunk.chunk_id are required")
	}
	err := s.md.ReportChunk(req.GetNodeId(), req.GetChunk().GetChunkId(), req.GetChunk().GetChecksum())
	if err != nil {
		return nil, toStatus(err)
	}
	return &gfspb.ReportChunkResponse{}, nil
}

// ReportBadReplica stops listing a replica that a client found corrupted or
// missing. The repair loop then copies the chunk from a good replica.
func (s *Server) ReportBadReplica(ctx context.Context, req *gfspb.ReportBadReplicaRequest) (*gfspb.ReportBadReplicaResponse, error) {
	if req.GetChunkId() == "" || req.GetAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "chunk_id and address are required")
	}
	if err := s.md.DropReplica(req.GetChunkId(), req.GetAddress()); err != nil {
		return nil, toStatus(err)
	}
	slog.Warn("bad replica reported", "chunk_id", req.GetChunkId(), "addr", req.GetAddress())
	return &gfspb.ReportBadReplicaResponse{}, nil
}

// Heartbeat records that a chunkserver is alive and tells it how the
// coordinator currently sees it.
func (s *Server) Heartbeat(ctx context.Context, req *gfspb.HeartbeatRequest) (*gfspb.HeartbeatResponse, error) {
	if req.GetNodeId() == "" || req.GetAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and address are required")
	}
	state := s.registry.Heartbeat(req.GetNodeId(), req.GetAddress(), time.Now())
	return &gfspb.HeartbeatResponse{
		State:               toProtoState(state),
		HeartbeatIntervalMs: heartbeatIntervalMs,
	}, nil
}

// toProtoState converts a NodeState to its protobuf form.
func toProtoState(s NodeState) gfspb.NodeState {
	switch s {
	case NodeHealthy:
		return gfspb.NodeState_NODE_STATE_HEALTHY
	case NodeSuspect:
		return gfspb.NodeState_NODE_STATE_SUSPECT
	case NodeUnavailable:
		return gfspb.NodeState_NODE_STATE_UNAVAILABLE
	default:
		return gfspb.NodeState_NODE_STATE_UNSPECIFIED
	}
}

// toPlacement converts a Chunk to the protobuf form sent to clients.
//
// Replicas are the chunk's Assigned addresses, in order, without a state;
// GetFileMetadata replaces them with orderReplicas (health-ordered, with state).
func toPlacement(c *Chunk) *gfspb.ChunkPlacement {
	p := &gfspb.ChunkPlacement{
		Chunk: &gfspb.ChunkInfo{
			ChunkId:  c.ID,
			Index:    uint32(c.Index),
			Length:   c.Length,
			Checksum: c.Checksum,
		},
	}
	for _, addr := range c.Assigned {
		p.Replicas = append(p.Replicas, &gfspb.ReplicaLocation{
			Address: addr,
			State:   gfspb.NodeState_NODE_STATE_UNSPECIFIED, // set by orderReplicas for reads
		})
	}
	return p
}

// replicaRank orders replicas for reads: lower is tried first.
func replicaRank(st NodeState, known bool) int {
	switch {
	case !known:
		return 1 // never heard from (e.g. no heartbeats yet): neutral
	case st == NodeHealthy:
		return 0
	case st == NodeSuspect:
		return 2
	default: // NodeUnavailable
		return 3
	}
}

// orderReplicas returns the replica locations for addrs, healthiest first.
// Unavailable replicas are kept (last) rather than dropped: the coordinator's
// view can be wrong, so they remain a last resort for the client.
func (s *Server) orderReplicas(addrs []string) []*gfspb.ReplicaLocation {
	type candidate struct {
		addr  string
		state NodeState
		known bool
	}

	cands := make([]candidate, 0, len(addrs))
	for _, a := range addrs {
		st, known := s.registry.StateOf(a)
		cands = append(cands, candidate{addr: a, state: st, known: known})
	}

	sort.SliceStable(cands, func(i, j int) bool {
		return replicaRank(cands[i].state, cands[i].known) < replicaRank(cands[j].state, cands[j].known)
	})

	out := make([]*gfspb.ReplicaLocation, 0, len(cands))
	for _, c := range cands {
		loc := &gfspb.ReplicaLocation{
			Address: c.addr,
			State:   gfspb.NodeState_NODE_STATE_UNSPECIFIED,
		}
		if c.known {
			loc.State = toProtoState(c.state)
		}
		out = append(out, loc)
	}
	return out
}

// validatePath rejects empty, overlong, or control-character paths.
func validatePath(p string) error {
	switch {
	case p == "":
		return status.Error(codes.InvalidArgument, "path is empty")
	case len(p) > maxPathLen:
		return status.Errorf(codes.InvalidArgument, "path is %d bytes, max %d", len(p), maxPathLen)
	case !utf8.ValidString(p):
		return status.Error(codes.InvalidArgument, "path is not valid UTF-8")
	}
	for _, r := range p {
		if unicode.IsControl(r) {
			return status.Errorf(codes.InvalidArgument, "path contains control character %U", r)
		}
	}
	return nil
}

// toStatus maps Metadata errors to gRPC status codes.
func toStatus(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, ErrFileExists):
		code = codes.AlreadyExists
	case errors.Is(err, ErrFileNotFound), errors.Is(err, ErrChunkNotFound):
		code = codes.NotFound
	case errors.Is(err, ErrChecksumMismatch), errors.Is(err, ErrLastReplica):
		code = codes.FailedPrecondition
	case errors.Is(err, ErrNoChunkservers):
		code = codes.Unavailable
	}
	return status.Error(code, fmt.Sprint(err))
}
