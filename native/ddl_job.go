package native

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/x"
)

// DDLJobKind identifies what type of index backfill/rebuild a persistent DDL job executes.
type DDLJobKind string

const (
	DDLJobFieldIndex     DDLJobKind = "field_index"
	DDLJobCompositeIndex DDLJobKind = "composite_index"
	DDLJobFacetIndex     DDLJobKind = "facet_index"
)

// DDLJobState tracks the durable lifecycle of a persistent DDL job.
type DDLJobState string

const (
	DDLJobPending   DDLJobState = "pending"
	DDLJobRunning   DDLJobState = "running"
	DDLJobCompleted DDLJobState = "completed"
	DDLJobFailed    DDLJobState = "failed"
)

const (
	ddlJobKeyPrefix   = "__ddl_job:"
	ddlJobLeaseSec    = 30
	ddlJobMaxRetries  = 5
)

// DDLJob is a crash-resumable, lease-protected persistent index backfill/rebuild job stored in KV.
// If the executing ZenGraph instance is killed or loses power mid-flight, another instance (or the
// restarted instance) automatically reclaims the expired lease and resumes from LastUID.
type DDLJob struct {
	ID           string       `json:"id"`
	NS           uint32       `json:"ns"`
	TypeName     string       `json:"typeName"`
	Kind         DDLJobKind   `json:"kind"`
	Field        CatalogField `json:"field,omitempty"`
	Composite    string       `json:"composite,omitempty"`
	EdgeAttr     string       `json:"edgeAttr,omitempty"`
	FacetNames   []string     `json:"facetNames,omitempty"`
	BatchSize    int          `json:"batchSize"`
	State        DDLJobState  `json:"state"`
	LastUID      uint64       `json:"lastUid"`
	Purged       bool         `json:"purged,omitempty"`
	Processed    int64        `json:"processed"`
	Retries      int          `json:"retries,omitempty"`
	Owner        string       `json:"owner,omitempty"`
	LeaseExpire  int64        `json:"leaseExpire,omitempty"`
	LastError    string       `json:"lastError,omitempty"`
	CreatedAt    int64        `json:"createdAt"`
	UpdatedAt    int64        `json:"updatedAt"`
	PromoteField bool         `json:"promoteField,omitempty"`
}

func encodeDDLJobKey(jobID string) []byte {
	return []byte(ddlJobKeyPrefix + jobID)
}

// CreateDDLJob persists a new DDLJob in KV with State=pending.
func (s *Store) CreateDDLJob(ctx context.Context, job *DDLJob) error {
	if s == nil || job == nil {
		return errors.New("native: nil store or ddl job")
	}
	now := time.Now().Unix()
	if job.ID == "" {
		uid, _, err := AllocateUids(1)
		if err != nil {
			job.ID = fmt.Sprintf("%d-%s-%s", now, job.TypeName, job.Kind)
		} else {
			job.ID = fmt.Sprintf("ddl-%d-%x", now, uid)
		}
	}
	if job.BatchSize <= 0 {
		job.BatchSize = defaultBackfillBatchSize
	}
	if job.State == "" {
		job.State = DDLJobPending
	}
	job.CreatedAt = now
	job.UpdatedAt = now
	return s.saveDDLJob(ctx, job)
}

func (s *Store) saveDDLJob(ctx context.Context, job *DDLJob) error {
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	wTxn := s.Begin(0, true)
	if err := wTxn.kvTxn.Set(encodeDDLJobKey(job.ID), raw); err != nil {
		wTxn.Discard()
		return err
	}
	if err := wTxn.Commit(ctx); err != nil {
		wTxn.Discard()
		return err
	}
	return nil
}

// GetDDLJob loads a persistent DDLJob by ID.
func (s *Store) GetDDLJob(ctx context.Context, jobID string) (*DDLJob, bool, error) {
	if s == nil {
		return nil, false, errors.New("native: store is nil")
	}
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	item, err := rTxn.Get(encodeDDLJobKey(jobID))
	if err != nil {
		return nil, false, nil
	}
	raw, err := item.ValueCopy(nil)
	if err != nil || len(raw) == 0 {
		return nil, false, nil
	}
	var job DDLJob
	if err := json.Unmarshal(raw, &job); err != nil {
		return nil, false, err
	}
	return &job, true, nil
}

// ListDDLJobs returns all persisted DDLJobs (optionally filtered by state when stateFilter != "").
func (s *Store) ListDDLJobs(ctx context.Context, stateFilter string) ([]*DDLJob, error) {
	if s == nil {
		return nil, errors.New("native: store is nil")
	}
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	prefix := []byte(ddlJobKeyPrefix)
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: true,
		PrefetchSize:   128,
	})
	defer it.Close()

	jobs := make([]*DDLJob, 0)
	for it.Seek(prefix); it.Valid(); it.Next() {
		k := it.Item().Key()
		if !bytes.HasPrefix(k, prefix) {
			break
		}
		raw, err := it.Item().ValueCopy(nil)
		if err != nil || len(raw) == 0 {
			continue
		}
		var j DDLJob
		if err := json.Unmarshal(raw, &j); err != nil {
			continue
		}
		if stateFilter != "" && string(j.State) != stateFilter {
			continue
		}
		jCopy := j
		jobs = append(jobs, &jCopy)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].CreatedAt > jobs[j].CreatedAt })
	return jobs, nil
}

// tryClaimDDLJobLease atomically claims an unexpired lease on `jobID` for `owner`.
// Under TiKV MVCC, concurrent claimants conflict and at most one wins.
func (s *Store) tryClaimDDLJobLease(ctx context.Context, jobID, owner string) (*DDLJob, bool, error) {
	wTxn := s.Begin(0, true)
	key := encodeDDLJobKey(jobID)
	item, err := wTxn.kvTxn.Get(key)
	if err != nil {
		wTxn.Discard()
		return nil, false, nil
	}
	raw, err := item.ValueCopy(nil)
	if err != nil || len(raw) == 0 {
		wTxn.Discard()
		return nil, false, nil
	}
	var job DDLJob
	if err := json.Unmarshal(raw, &job); err != nil {
		wTxn.Discard()
		return nil, false, err
	}
	now := time.Now().Unix()
	if job.State == DDLJobCompleted || job.State == DDLJobFailed {
		wTxn.Discard()
		return nil, false, nil
	}
	if job.State == DDLJobRunning && job.Owner != "" && job.Owner != owner && job.LeaseExpire > now {
		wTxn.Discard()
		return nil, false, nil
	}
	job.State = DDLJobRunning
	job.Owner = owner
	job.LeaseExpire = now + ddlJobLeaseSec
	job.UpdatedAt = now
	newRaw, err := json.Marshal(&job)
	if err != nil {
		wTxn.Discard()
		return nil, false, err
	}
	if err := wTxn.kvTxn.Set(key, newRaw); err != nil {
		wTxn.Discard()
		return nil, false, err
	}
	if err := wTxn.Commit(ctx); err != nil {
		wTxn.Discard()
		return nil, false, nil // lost lease race
	}
	return &job, true, nil
}

// RunDDLJob claims and executes a persistent DDLJob from its saved LastUID checkpoint to completion.
// Each completed batch atomically advances LastUID and renews the lease.
func (s *Store) RunDDLJob(ctx context.Context, jobID, owner string) (*DDLJob, error) {
	job, claimed, err := s.tryClaimDDLJobLease(ctx, jobID, owner)
	if err != nil {
		return nil, err
	}
	if !claimed || job == nil {
		cur, _, gerr := s.GetDDLJob(ctx, jobID)
		return cur, gerr
	}

	onCheckpoint := func(lastUID uint64, batchProcessed int64) error {
		now := time.Now().Unix()
		job.LastUID = lastUID
		job.Processed += batchProcessed
		job.LeaseExpire = now + ddlJobLeaseSec
		job.UpdatedAt = now
		return s.saveDDLJob(ctx, job)
	}

	var runErr error
	switch job.Kind {
	case DDLJobFieldIndex:
		// If this is an HNSW rebuild and stale graph keys have not been purged yet,
		// purge once and checkpoint Purged=true before inserting live vectors so crash-resume
		// never wipes already-rebuilt vectors.
		hasHNSW := false
		for _, tk := range job.Field.Tokenizers {
			if tk == "hnsw" {
				hasHNSW = true
				break
			}
		}
		if hasHNSW && !job.Purged {
			for _, suffix := range []string{"__vector", "__vector_entry", "__vector_dead"} {
				if err := s.purgeAttrDataKeys(ctx, job.NS, job.Field.Predicate+suffix, 500); err != nil {
					runErr = err
					break
				}
			}
			if runErr == nil {
				DefaultVectorCache().InvalidateAll()
				job.Purged = true
				job.LastUID = 0
				job.UpdatedAt = time.Now().Unix()
				runErr = s.saveDDLJob(ctx, job)
			}
		}
		if runErr == nil {
			_, runErr = s.backfillFieldIndexWithCheckpoint(
				ctx, job.NS, job.TypeName, job.Field, job.BatchSize, job.LastUID, true, onCheckpoint,
			)
		}

	case DDLJobCompositeIndex:
		_, runErr = s.backfillCompositeIndexesWithCheckpoint(
			ctx, job.NS, job.TypeName, job.Composite, job.BatchSize, job.LastUID, onCheckpoint,
		)

	case DDLJobFacetIndex:
		_, runErr = s.backfillFacetIndexWithCheckpoint(
			ctx, job.NS, job.TypeName, job.EdgeAttr, job.FacetNames, job.BatchSize, job.LastUID, onCheckpoint,
		)

	default:
		runErr = fmt.Errorf("native: unknown ddl job kind %q", job.Kind)
	}

	now := time.Now().Unix()
	if runErr != nil {
		// If cancelled due to shutdown/timeout, leave as running with expired lease so
		// another worker (or restarted instance) immediately resumes from LastUID.
		if ctx.Err() != nil {
			return job, runErr
		}
		job.Retries++
		job.LastError = runErr.Error()
		job.UpdatedAt = now
		job.LeaseExpire = 0
		if job.Retries >= ddlJobMaxRetries {
			job.State = DDLJobFailed
		} else {
			job.State = DDLJobPending
		}
		_ = s.saveDDLJob(context.Background(), job)
		return job, runErr
	}

	// Promote write_only field / composite index to public on completion.
	if job.PromoteField {
		if err := s.promoteDDLJobTarget(ctx, job); err != nil {
			job.LastError = err.Error()
			job.UpdatedAt = now
			job.LeaseExpire = 0
			job.State = DDLJobPending
			_ = s.saveDDLJob(context.Background(), job)
			return job, err
		}
	}

	job.State = DDLJobCompleted
	job.LastError = ""
	job.LeaseExpire = 0
	job.UpdatedAt = now
	if err := s.saveDDLJob(ctx, job); err != nil {
		return job, err
	}
	return job, nil
}

func (s *Store) promoteDDLJobTarget(ctx context.Context, job *DDLJob) error {
	typeID := flat.TypeNameToTypeID(job.TypeName)
	catSchema, ok := DefaultCatalog().GetSchema(job.NS, typeID)
	if !ok {
		return nil
	}
	updated := *catSchema
	changed := false
	switch job.Kind {
	case DDLJobFieldIndex:
		updated.Fields = make([]CatalogField, len(catSchema.Fields))
		copy(updated.Fields, catSchema.Fields)
		for i := range updated.Fields {
			if updated.Fields[i].Predicate == job.Field.Predicate && updated.Fields[i].State != FieldStatePublic {
				updated.Fields[i].State = FieldStatePublic
				changed = true
			}
		}
	case DDLJobCompositeIndex:
		updated.CompositeIndexes = make([]CatalogCompositeIndex, len(catSchema.CompositeIndexes))
		copy(updated.CompositeIndexes, catSchema.CompositeIndexes)
		for i := range updated.CompositeIndexes {
			if (job.Composite == "" || updated.CompositeIndexes[i].Name == job.Composite) &&
				updated.CompositeIndexes[i].State != FieldStatePublic {
				updated.CompositeIndexes[i].State = FieldStatePublic
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	_, err := s.PublishSchemas(ctx, job.NS, []CatalogSchema{updated})
	return err
}

// RecoverPendingDDLJobs scans for any pending or lease-expired running DDLJobs and resumes them.
// Returns the number of jobs completed in this sweep.
func (s *Store) RecoverPendingDDLJobs(ctx context.Context, owner string) (int, error) {
	jobs, err := s.ListDDLJobs(ctx, "")
	if err != nil {
		return 0, err
	}
	now := time.Now().Unix()
	completed := 0
	for _, j := range jobs {
		if ctx.Err() != nil {
			return completed, ctx.Err()
		}
		if j.State == DDLJobCompleted || j.State == DDLJobFailed {
			continue
		}
		if j.State == DDLJobRunning && j.Owner != "" && j.Owner != owner && j.LeaseExpire > now {
			continue
		}
		res, runErr := s.RunDDLJob(ctx, j.ID, owner)
		if runErr == nil && res != nil && res.State == DDLJobCompleted {
			completed++
		}
	}
	return completed, nil
}

var ddlWorkerOnce sync.Map // map[*Store]bool

// StartBackgroundDDLWorker starts a lightweight background goroutine that periodically
// recovers and resumes any pending or lease-expired DDLJobs (crash recovery + multi-instance takeover).
func (s *Store) StartBackgroundDDLWorker(ctx context.Context, interval time.Duration, owner string) {
	if s == nil {
		return
	}
	if _, loaded := ddlWorkerOnce.LoadOrStore(s, true); loaded {
		return
	}
	if interval <= 0 {
		interval = 2 * time.Second
	}
	if owner == "" {
		owner = fmt.Sprintf("ddl-worker-%d", time.Now().UnixNano())
	}
	go func() {
		// Run one immediate recovery sweep on startup so crash-interrupted jobs resume right away.
		_, _ = s.RecoverPendingDDLJobs(ctx, owner)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = s.RecoverPendingDDLJobs(ctx, owner)
			}
		}
	}()
}
