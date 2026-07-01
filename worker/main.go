// Command worker is a single binary that runs one of five roles, selected with
// the --role flag. Routing between the capability-isolated workers is done
// purely with Temporal task queues.
//
//	fileshare     -> queue "fileshare":   reads a file from the share, computes
//	                 its SHA256, and (via a presigned URL) uploads the bytes
//	                 DIRECTLY to the object store. Talks to Temporal (control)
//	                 and, for the upload only, outbound to the object store
//	                 (data). Holds NO storage credentials -- it only uses a
//	                 short-lived URL minted by the central. With --watch it
//	                 continuously syncs the share.
//	upload        -> queue "upload":      mints presigned upload URLs, verifies
//	                 the stored object, moves objects to the archive bucket, and
//	                 sends failure notifications. Holds the object-store creds.
//	database      -> queue "database":    writes one metadata row per event.
//	orchestrator  -> queue "transfer-orchestration": runs the workflows.
//	starter       -> one-shot client that triggers a single transfer.
//
// File bytes NEVER travel through Temporal (they go agent -> object store
// directly), so there is no payload-size limit: large files (100s of MB) work.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Task queues.
const (
	OrchestrationTaskQueue = "transfer-orchestration"
	FileshareTaskQueue     = "fileshare"
	UploadTaskQueue        = "upload"
	DatabaseTaskQueue      = "database"
)

// Activity names.
const (
	StatAndHashActivityName      = "StatAndHash"
	CheckObjectActivityName      = "CheckObject"
	MintUploadURLActivityName    = "MintUploadURL"
	UploadToURLActivityName      = "UploadToURL"
	VerifyObjectActivityName     = "VerifyObject"
	ArchiveObjectActivityName    = "ArchiveObject"
	WriteMetadataActivityName    = "WriteMetadata"
	SendNotificationActivityName = "SendNotification"
)

// Recorded actions.
const (
	ActionUploaded = "uploaded"
	ActionArchived = "archived"
	// ActionAlreadyPresent: the central already had this exact content.
	ActionAlreadyPresent = "already-present"
)

const TemporalNamespace = "default"

// ---------------------------------------------------------------------------
// Payloads. None of these carry file bytes.
// ---------------------------------------------------------------------------

type TransferInput struct {
	Filename string `json:"filename"`
	Archive  bool   `json:"archive"`
}

type ArchiveInput struct {
	Filename string `json:"filename"`
}

type CheckResult struct {
	Exists bool `json:"exists"`
}

// StatResult is produced by the agent: file metadata plus the endpoint the
// agent can reach the object store on (so the central presigns for it).
type StatResult struct {
	Filename      string    `json:"filename"`
	SizeBytes     int64     `json:"size_bytes"`
	SHA256        string    `json:"sha256"`
	ModifiedAt    time.Time `json:"modified_at"`
	AgentEndpoint string    `json:"agent_endpoint"`
}

type MintInput struct {
	Bucket        string `json:"bucket"`
	Key           string `json:"key"`
	AgentEndpoint string `json:"agent_endpoint"`
}

type MintResult struct {
	URL    string `json:"url"`
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}

type UploadURLInput struct {
	Filename     string `json:"filename"`
	URL          string `json:"url"`
	ExpectedSize int64  `json:"expected_size"`
}

type UploadDoneResult struct {
	BytesSent int64 `json:"bytes_sent"`
}

type VerifyInput struct {
	Bucket       string `json:"bucket"`
	Key          string `json:"key"`
	ExpectedSize int64  `json:"expected_size"`
}

type VerifyResult struct {
	VersionID string `json:"version_id"`
	Verified  bool   `json:"verified"`
}

type ArchiveResult struct {
	Found     bool   `json:"found"`
	Filename  string `json:"filename"`
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	VersionID string `json:"version_id"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

type MetaInput struct {
	Filename         string     `json:"filename"`
	Bucket           string     `json:"bucket"`
	Key              string     `json:"key"`
	VersionID        string     `json:"version_id"`
	SizeBytes        int64      `json:"size_bytes"`
	SHA256           string     `json:"sha256"`
	Verified         bool       `json:"verified"`
	SourceModifiedAt *time.Time `json:"source_modified_at"`
	Action           string     `json:"action"`
}

type MetadataResult struct {
	ID      int64 `json:"id"`
	Version int   `json:"version"`
}

type NotifyInput struct {
	Filename string `json:"filename"`
	Stage    string `json:"stage"`
	Reason   string `json:"reason"`
}

type TransferResult struct {
	Filename string `json:"filename"`
	Action   string `json:"action"`
	Bucket   string `json:"bucket"`
	Key      string `json:"key"`
	Version  int    `json:"version"`
	SHA256   string `json:"sha256"`
	Verified bool   `json:"verified"`
	RowID    int64  `json:"row_id"`
}

// ---------------------------------------------------------------------------
// Workflows.
// ---------------------------------------------------------------------------

func opts(queue string, timeout time.Duration) workflow.ActivityOptions {
	return workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: timeout}
}

// TransferWorkflow: stat+hash on the agent, mint a presigned URL centrally, the
// agent uploads the bytes directly to the object store, the central verifies
// the stored object, then the metadata is recorded. No bytes cross Temporal.
func TransferWorkflow(ctx workflow.Context, in TransferInput) (TransferResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("TransferWorkflow started", "filename", in.Filename)

	// 1) Agent: metadata + local hash (no bytes).
	var meta StatResult
	c1 := workflow.WithActivityOptions(ctx, opts(FileshareTaskQueue, 10*time.Minute))
	if err := workflow.ExecuteActivity(c1, StatAndHashActivityName, in).Get(c1, &meta); err != nil {
		notifyFailure(ctx, in.Filename, "stat", err)
		return TransferResult{}, fmt.Errorf("stat step: %w", err)
	}
	bucket := activeBucketName(in.Archive)
	key := in.Filename

	// Skip only if the object is ALREADY in the store. This checks the real
	// bucket (not local state, not the DB), so a missing/wiped object is
	// re-uploaded even if the watcher previously marked it done -- robust
	// against state drift after a reset. A changed file has a different size,
	// so it is re-uploaded too.
	var chk CheckResult
	cchk := workflow.WithActivityOptions(ctx, opts(UploadTaskQueue, 30*time.Second))
	if err := workflow.ExecuteActivity(cchk, CheckObjectActivityName, VerifyInput{Bucket: bucket, Key: key, ExpectedSize: meta.SizeBytes}).Get(cchk, &chk); err != nil {
		notifyFailure(ctx, in.Filename, "check", err)
		return TransferResult{}, fmt.Errorf("check step: %w", err)
	}
	if chk.Exists {
		logger.Info("object already in store, skipping upload", "filename", in.Filename)
		return TransferResult{Filename: in.Filename, Action: ActionAlreadyPresent, Bucket: bucket, Key: key, SHA256: meta.SHA256, Verified: true}, nil
	}

	// 2) Central: mint a presigned PUT URL for the agent's endpoint.
	var mint MintResult
	c2 := workflow.WithActivityOptions(ctx, opts(UploadTaskQueue, 30*time.Second))
	if err := workflow.ExecuteActivity(c2, MintUploadURLActivityName, MintInput{Bucket: bucket, Key: key, AgentEndpoint: meta.AgentEndpoint}).Get(c2, &mint); err != nil {
		notifyFailure(ctx, in.Filename, "mint-url", err)
		return TransferResult{}, fmt.Errorf("mint url step: %w", err)
	}

	// 3) Agent: upload the bytes DIRECTLY to the object store (data plane).
	var done UploadDoneResult
	c3 := workflow.WithActivityOptions(ctx, opts(FileshareTaskQueue, 60*time.Minute))
	if err := workflow.ExecuteActivity(c3, UploadToURLActivityName, UploadURLInput{Filename: in.Filename, URL: mint.URL, ExpectedSize: meta.SizeBytes}).Get(c3, &done); err != nil {
		notifyFailure(ctx, in.Filename, "upload", err)
		return TransferResult{}, fmt.Errorf("upload step: %w", err)
	}

	// 4) Central: independently verify the stored object.
	var ver VerifyResult
	c4 := workflow.WithActivityOptions(ctx, opts(UploadTaskQueue, 5*time.Minute))
	if err := workflow.ExecuteActivity(c4, VerifyObjectActivityName, VerifyInput{Bucket: bucket, Key: key, ExpectedSize: meta.SizeBytes}).Get(c4, &ver); err != nil {
		notifyFailure(ctx, in.Filename, "verify", err)
		return TransferResult{}, fmt.Errorf("verify step: %w", err)
	}

	// 5) Central: record metadata.
	var row MetadataResult
	c5 := workflow.WithActivityOptions(ctx, opts(DatabaseTaskQueue, time.Minute))
	modified := meta.ModifiedAt
	metaIn := MetaInput{
		Filename: meta.Filename, Bucket: bucket, Key: key, VersionID: ver.VersionID,
		SizeBytes: meta.SizeBytes, SHA256: meta.SHA256, Verified: ver.Verified,
		SourceModifiedAt: &modified, Action: ActionUploaded,
	}
	if err := workflow.ExecuteActivity(c5, WriteMetadataActivityName, metaIn).Get(c5, &row); err != nil {
		notifyFailure(ctx, in.Filename, "database", err)
		return TransferResult{}, fmt.Errorf("write metadata step: %w", err)
	}

	logger.Info("TransferWorkflow completed", "row_id", row.ID, "version", row.Version)
	return TransferResult{
		Filename: meta.Filename, Action: ActionUploaded, Bucket: bucket, Key: key,
		Version: row.Version, SHA256: meta.SHA256, Verified: ver.Verified, RowID: row.ID,
	}, nil
}

// ArchiveWorkflow moves a deleted file's object to the archive bucket (central
// only; the agent is not involved) and records the event.
func ArchiveWorkflow(ctx workflow.Context, in ArchiveInput) (TransferResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("ArchiveWorkflow started", "filename", in.Filename)

	var arch ArchiveResult
	c1 := workflow.WithActivityOptions(ctx, opts(UploadTaskQueue, 30*time.Minute))
	if err := workflow.ExecuteActivity(c1, ArchiveObjectActivityName, in).Get(c1, &arch); err != nil {
		notifyFailure(ctx, in.Filename, "archive", err)
		return TransferResult{}, fmt.Errorf("archive step: %w", err)
	}
	if !arch.Found {
		logger.Info("nothing to archive", "filename", in.Filename)
		return TransferResult{Filename: in.Filename, Action: "unchanged"}, nil
	}

	var row MetadataResult
	c2 := workflow.WithActivityOptions(ctx, opts(DatabaseTaskQueue, time.Minute))
	metaIn := MetaInput{
		Filename: arch.Filename, Bucket: arch.Bucket, Key: arch.Key, VersionID: arch.VersionID,
		SizeBytes: arch.SizeBytes, SHA256: arch.SHA256, Verified: true, Action: ActionArchived,
	}
	if err := workflow.ExecuteActivity(c2, WriteMetadataActivityName, metaIn).Get(c2, &row); err != nil {
		notifyFailure(ctx, in.Filename, "database", err)
		return TransferResult{}, fmt.Errorf("write archive metadata step: %w", err)
	}

	logger.Info("ArchiveWorkflow completed", "row_id", row.ID)
	return TransferResult{
		Filename: arch.Filename, Action: ActionArchived, Bucket: arch.Bucket, Key: arch.Key,
		Version: row.Version, SHA256: arch.SHA256, Verified: true, RowID: row.ID,
	}, nil
}

func activeBucketName(archive bool) string {
	if archive {
		return getenv("S3_ARCHIVE_BUCKET", "transfers-archive")
	}
	return getenv("S3_ACTIVE_BUCKET", "transfers-active")
}

func notifyFailure(ctx workflow.Context, filename, stage string, cause error) {
	nctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           UploadTaskQueue,
		StartToCloseTimeout: 20 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 2},
	})
	_ = workflow.ExecuteActivity(nctx, SendNotificationActivityName, NotifyInput{
		Filename: filename, Stage: stage, Reason: cause.Error(),
	}).Get(nctx, nil)
}

// ---------------------------------------------------------------------------
// Fileshare (agent) activities. NO storage credentials.
// ---------------------------------------------------------------------------

type fileshareActivities struct {
	shareDir       string
	publicEndpoint string // how THIS agent reaches the object store (for presign)
}

// StatAndHash returns file metadata + local SHA256 (streamed, any size). No
// bytes are returned.
func (a *fileshareActivities) StatAndHash(ctx context.Context, in TransferInput) (StatResult, error) {
	logger := activity.GetLogger(ctx)
	path := filepath.Join(a.shareDir, in.Filename)
	info, err := os.Stat(path)
	if err != nil {
		return StatResult{}, fmt.Errorf("stat %s: %w", path, err)
	}
	sha, err := hashFile(path)
	if err != nil {
		return StatResult{}, fmt.Errorf("hash %s: %w", path, err)
	}
	logger.Info("stat+hash", "file", in.Filename, "size", info.Size(), "sha256", sha)
	return StatResult{
		Filename: in.Filename, SizeBytes: info.Size(), SHA256: sha,
		ModifiedAt: info.ModTime(), AgentEndpoint: a.publicEndpoint,
	}, nil
}

// UploadToURL streams the file straight to the presigned URL (agent -> object
// store). The bytes never touch Temporal.
func (a *fileshareActivities) UploadToURL(ctx context.Context, in UploadURLInput) (UploadDoneResult, error) {
	logger := activity.GetLogger(ctx)
	path := filepath.Join(a.shareDir, in.Filename)
	f, err := os.Open(path)
	if err != nil {
		return UploadDoneResult{}, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, in.URL, f)
	if err != nil {
		return UploadDoneResult{}, err
	}
	req.ContentLength = in.ExpectedSize // fixed-length streaming PUT
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return UploadDoneResult{}, fmt.Errorf("PUT to object store: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return UploadDoneResult{}, fmt.Errorf("object store returned %d: %s", resp.StatusCode, string(body))
	}
	logger.Info("uploaded directly to object store", "file", in.Filename, "bytes", in.ExpectedSize)
	return UploadDoneResult{BytesSent: in.ExpectedSize}, nil
}

// ---------------------------------------------------------------------------
// Upload (central) activities. Holds the object-store credentials.
// ---------------------------------------------------------------------------

type uploadActivities struct {
	cfg              aws.Config
	internal         *s3.Client // reaches the object store on the central network
	internalEndpoint string
	activeBucket     string
	archiveBucket    string
}

// MintUploadURL presigns a PUT for the endpoint the agent will use.
func (a *uploadActivities) MintUploadURL(ctx context.Context, in MintInput) (MintResult, error) {
	logger := activity.GetLogger(ctx)
	cl := s3ClientFor(a.cfg, in.AgentEndpoint)
	ps := s3.NewPresignClient(cl)
	pr, err := ps.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(in.Bucket), Key: aws.String(in.Key),
	}, func(o *s3.PresignOptions) { o.Expires = 10 * time.Minute })
	if err != nil {
		return MintResult{}, fmt.Errorf("presign put %s/%s: %w", in.Bucket, in.Key, err)
	}
	logger.Info("minted presigned PUT url", "bucket", in.Bucket, "key", in.Key, "endpoint", in.AgentEndpoint)
	return MintResult{URL: pr.URL, Bucket: in.Bucket, Key: in.Key}, nil
}

// CheckObject reports whether the object is already in the store with the
// expected size (a real store lookup, so it detects wiped/missing objects and
// changed files regardless of local state or the DB).
func (a *uploadActivities) CheckObject(ctx context.Context, in VerifyInput) (CheckResult, error) {
	head, err := a.internal.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(in.Bucket), Key: aws.String(in.Key)})
	if err != nil {
		var nf *types.NotFound
		var nsk *types.NoSuchKey
		if errors.As(err, &nf) || errors.As(err, &nsk) {
			return CheckResult{Exists: false}, nil
		}
		return CheckResult{}, fmt.Errorf("head %s/%s: %w", in.Bucket, in.Key, err)
	}
	size := int64(-1)
	if head.ContentLength != nil {
		size = *head.ContentLength
	}
	return CheckResult{Exists: size == in.ExpectedSize}, nil
}

// VerifyObject confirms the object exists with the expected size (independent
// central check) and returns its version id.
func (a *uploadActivities) VerifyObject(ctx context.Context, in VerifyInput) (VerifyResult, error) {
	logger := activity.GetLogger(ctx)
	head, err := a.internal.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(in.Bucket), Key: aws.String(in.Key)})
	if err != nil {
		return VerifyResult{}, fmt.Errorf("head %s/%s: %w", in.Bucket, in.Key, err)
	}
	var size int64 = -1
	if head.ContentLength != nil {
		size = *head.ContentLength
	}
	if size != in.ExpectedSize {
		return VerifyResult{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("stored size mismatch for %s/%s: expected %d got %d", in.Bucket, in.Key, in.ExpectedSize, size),
			"SizeMismatch", nil)
	}
	versionID := ""
	if head.VersionId != nil {
		versionID = *head.VersionId
	}
	logger.Info("verified stored object", "bucket", in.Bucket, "key", in.Key, "size", size)
	return VerifyResult{VersionID: versionID, Verified: true}, nil
}

// ArchiveObject moves an object from the active bucket to the archive bucket.
func (a *uploadActivities) ArchiveObject(ctx context.Context, in ArchiveInput) (ArchiveResult, error) {
	logger := activity.GetLogger(ctx)
	key := in.Filename

	data, err := a.getObjectBytes(ctx, a.activeBucket, key)
	if err != nil {
		var nsk *types.NoSuchKey
		if errors.As(err, &nsk) {
			return ArchiveResult{Found: false, Filename: in.Filename}, nil
		}
		return ArchiveResult{}, fmt.Errorf("get %s/%s: %w", a.activeBucket, key, err)
	}

	out, err := a.internal.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(a.archiveBucket), Key: aws.String(key), Body: bytes.NewReader(data),
	})
	if err != nil {
		return ArchiveResult{}, fmt.Errorf("put %s/%s: %w", a.archiveBucket, key, err)
	}
	versionID := ""
	if out.VersionId != nil {
		versionID = *out.VersionId
	}
	if _, err := a.internal.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(a.activeBucket), Key: aws.String(key)}); err != nil {
		return ArchiveResult{}, fmt.Errorf("delete %s/%s: %w", a.activeBucket, key, err)
	}

	sum := sha256.Sum256(data)
	logger.Info("archived object", "to", a.archiveBucket, "key", key)
	return ArchiveResult{
		Found: true, Filename: in.Filename, Bucket: a.archiveBucket, Key: key,
		VersionID: versionID, SizeBytes: int64(len(data)), SHA256: hex.EncodeToString(sum[:]),
	}, nil
}

func (a *uploadActivities) getObjectBytes(ctx context.Context, bucket, key string) ([]byte, error) {
	obj, err := a.internal.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}
	defer obj.Body.Close()
	return io.ReadAll(obj.Body)
}

type notifyActivities struct {
	webhookURL string
}

func (n *notifyActivities) SendNotification(ctx context.Context, in NotifyInput) error {
	logger := activity.GetLogger(ctx)
	msg := fmt.Sprintf("Transfer FAILED: file=%q stage=%s reason=%s", in.Filename, in.Stage, in.Reason)
	if n.webhookURL == "" {
		logger.Warn("failure notification (set NOTIFY_WEBHOOK_URL to actually send)", "message", msg)
		log.Printf("[notify] %s", msg)
		return nil
	}
	payload, _ := json.Marshal(map[string]string{"text": msg})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.webhookURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("post notification: %w", err)
	}
	defer resp.Body.Close()
	logger.Info("failure notification sent", "status", resp.StatusCode)
	return nil
}

// ---------------------------------------------------------------------------
// Database activity.
// ---------------------------------------------------------------------------

type databaseActivities struct {
	db *sql.DB
}

func (a *databaseActivities) WriteMetadata(ctx context.Context, in MetaInput) (MetadataResult, error) {
	logger := activity.GetLogger(ctx)
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return MetadataResult{}, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	var cur int
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM file_transfers WHERE filename = $1`, in.Filename,
	).Scan(&cur); err != nil {
		return MetadataResult{}, fmt.Errorf("read current version: %w", err)
	}
	version := cur
	if in.Action == ActionUploaded {
		version = cur + 1
	}

	var srcMod sql.NullTime
	if in.SourceModifiedAt != nil {
		srcMod = sql.NullTime{Time: *in.SourceModifiedAt, Valid: true}
	}
	var versionID sql.NullString
	if in.VersionID != "" {
		versionID = sql.NullString{String: in.VersionID, Valid: true}
	}

	var id int64
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO file_transfers
		   (filename, s3_bucket, s3_key, s3_version_id, version, size_bytes, sha256, verified, source_modified_at, action, recorded_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, now())
		 RETURNING id`,
		in.Filename, in.Bucket, in.Key, versionID, version, in.SizeBytes, in.SHA256, in.Verified, srcMod, in.Action,
	).Scan(&id); err != nil {
		return MetadataResult{}, fmt.Errorf("insert file_transfers: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return MetadataResult{}, fmt.Errorf("commit: %w", err)
	}

	logger.Info("wrote metadata row", "id", id, "filename", in.Filename, "action", in.Action, "version", version)
	return MetadataResult{ID: id, Version: version}, nil
}

// ---------------------------------------------------------------------------
// Entry point and per-role setup.
// ---------------------------------------------------------------------------

func main() {
	role := flag.String("role", "", "worker role: fileshare | upload | database | orchestrator | starter")
	file := flag.String("file", "sample.txt", "starter only: file in the share to transfer")
	archive := flag.Bool("archive", false, "starter only: route the transfer to the archive bucket")
	watch := flag.Bool("watch", false, "fileshare only: continuously sync the share")
	watchInterval := flag.String("watch-interval", getenv("WATCH_INTERVAL", "3s"), "fileshare --watch: poll interval (e.g. 3s)")
	flag.Parse()

	switch *role {
	case "fileshare", "upload", "database", "orchestrator", "starter":
	default:
		log.Fatalf("unknown or missing --role %q; expected fileshare|upload|database|orchestrator|starter", *role)
	}

	c, err := dialTemporal(getenv("TEMPORAL_ADDRESS", "temporal:7233"))
	if err != nil {
		log.Fatalf("connect to Temporal: %v", err)
	}
	defer c.Close()

	switch *role {
	case "fileshare":
		runFileshareWorker(c, *watch, *watchInterval)
	case "upload":
		runUploadWorker(c)
	case "database":
		runDatabaseWorker(c)
	case "orchestrator":
		runOrchestratorWorker(c)
	case "starter":
		runStarter(c, *file, *archive)
	}
}

func dialTemporal(addr string) (client.Client, error) {
	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		c, err := client.Dial(client.Options{HostPort: addr, Namespace: TemporalNamespace})
		if err == nil {
			log.Printf("connected to Temporal at %s (namespace %q)", addr, TemporalNamespace)
			return c, nil
		}
		lastErr = err
		log.Printf("waiting for Temporal at %s (attempt %d/30): %v", addr, attempt, err)
		time.Sleep(2 * time.Second)
	}
	return nil, lastErr
}

func runFileshareWorker(c client.Client, watch bool, watchInterval string) {
	shareDir := getenv("SHARE_DIR", "/incoming")
	acts := &fileshareActivities{
		shareDir:       shareDir,
		publicEndpoint: getenv("S3_PUBLIC_ENDPOINT", "http://localhost:9000"),
	}

	w := worker.New(c, FileshareTaskQueue, worker.Options{})
	w.RegisterActivityWithOptions(acts.StatAndHash, activity.RegisterOptions{Name: StatAndHashActivityName})
	w.RegisterActivityWithOptions(acts.UploadToURL, activity.RegisterOptions{Name: UploadToURLActivityName})

	if watch {
		interval, err := time.ParseDuration(watchInterval)
		if err != nil || interval <= 0 {
			log.Fatalf("invalid --watch-interval %q: %v", watchInterval, err)
		}
		stateFile := getenv("WATCHER_STATE_FILE", defaultStateFile())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go runSyncWatcher(ctx, c, shareDir, stateFile, interval)
	}

	log.Printf("fileshare worker polling %q (share=%s watch=%v object-store=%s) -- no stored storage credentials",
		FileshareTaskQueue, shareDir, watch, acts.publicEndpoint)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("fileshare worker stopped: %v", err)
	}
}

func runUploadWorker(c client.Client) {
	cfg, err := loadAWSConfig(context.Background())
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}
	internalEndpoint := getenv("S3_ENDPOINT", "http://minio:9000")
	upload := &uploadActivities{
		cfg:              cfg,
		internal:         s3ClientFor(cfg, internalEndpoint),
		internalEndpoint: internalEndpoint,
		activeBucket:     getenv("S3_ACTIVE_BUCKET", "transfers-active"),
		archiveBucket:    getenv("S3_ARCHIVE_BUCKET", "transfers-archive"),
	}
	notify := &notifyActivities{webhookURL: os.Getenv("NOTIFY_WEBHOOK_URL")}

	w := worker.New(c, UploadTaskQueue, worker.Options{})
	w.RegisterActivityWithOptions(upload.CheckObject, activity.RegisterOptions{Name: CheckObjectActivityName})
	w.RegisterActivityWithOptions(upload.MintUploadURL, activity.RegisterOptions{Name: MintUploadURLActivityName})
	w.RegisterActivityWithOptions(upload.VerifyObject, activity.RegisterOptions{Name: VerifyObjectActivityName})
	w.RegisterActivityWithOptions(upload.ArchiveObject, activity.RegisterOptions{Name: ArchiveObjectActivityName})
	w.RegisterActivityWithOptions(notify.SendNotification, activity.RegisterOptions{Name: SendNotificationActivityName})

	log.Printf("upload worker polling %q (active=%s archive=%s notify=%v)",
		UploadTaskQueue, upload.activeBucket, upload.archiveBucket, notify.webhookURL != "")
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("upload worker stopped: %v", err)
	}
}

func runDatabaseWorker(c client.Client) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL is required for the database worker")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	for attempt := 1; attempt <= 30; attempt++ {
		if err = db.Ping(); err == nil {
			break
		}
		log.Printf("waiting for app-postgres (attempt %d/30): %v", attempt, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("app-postgres not reachable: %v", err)
	}

	acts := &databaseActivities{db: db}
	w := worker.New(c, DatabaseTaskQueue, worker.Options{})
	w.RegisterActivityWithOptions(acts.WriteMetadata, activity.RegisterOptions{Name: WriteMetadataActivityName})

	log.Printf("database worker polling %q", DatabaseTaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("database worker stopped: %v", err)
	}
}

func runOrchestratorWorker(c client.Client) {
	w := worker.New(c, OrchestrationTaskQueue, worker.Options{})
	w.RegisterWorkflow(TransferWorkflow)
	w.RegisterWorkflow(ArchiveWorkflow)

	log.Printf("orchestrator worker polling %q", OrchestrationTaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("orchestrator worker stopped: %v", err)
	}
}

func runStarter(c client.Client, file string, archive bool) {
	ctx := context.Background()
	wfID := fmt.Sprintf("transfer-%s-%d", file, time.Now().Unix())
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: wfID, TaskQueue: OrchestrationTaskQueue,
	}, TransferWorkflow, TransferInput{Filename: file, Archive: archive})
	if err != nil {
		log.Fatalf("start workflow: %v", err)
	}
	log.Printf("started workflow id=%s run=%s", run.GetID(), run.GetRunID())

	var res TransferResult
	if err := run.Get(ctx, &res); err != nil {
		log.Fatalf("workflow failed: %v", err)
	}
	log.Printf("transfer %s: file=%s bucket=%s key=%s version=%d verified=%v db_row=%d",
		res.Action, res.Filename, res.Bucket, res.Key, res.Version, res.Verified, res.RowID)
}

// ---------------------------------------------------------------------------
// Sync watcher (fileshare --watch).
// ---------------------------------------------------------------------------

type watchEntry struct {
	ModUnix       int64  `json:"mod_unix"`
	Size          int64  `json:"size"`
	SHA256        string `json:"sha256"`
	Uploaded      bool   `json:"uploaded"`                 // confirmed present centrally
	FailCount     int    `json:"fail_count,omitempty"`     // consecutive failures
	NextRetryUnix int64  `json:"next_retry_unix,omitempty"`
}

type watchState struct {
	Files map[string]watchEntry `json:"files"`
}

func runSyncWatcher(ctx context.Context, c client.Client, shareDir, stateFile string, interval time.Duration) {
	state := loadWatchState(stateFile)
	log.Printf("sync watcher started: polling %s every %s (state=%s, %d known files)",
		shareDir, interval, stateFile, len(state.Files))

	poll := time.NewTicker(interval)
	defer poll.Stop()

	// Periodic full reconciliation: mark every known file for re-verification so
	// the following polls re-check each one against the real store (catches
	// objects deleted from the bucket while running, or any drift). Startup
	// re-verification always happens; set RECONCILE_INTERVAL=0 to disable the
	// periodic one.
	var reconcileC <-chan time.Time
	if d, err := time.ParseDuration(getenv("RECONCILE_INTERVAL", "1h")); err == nil && d > 0 {
		rt := time.NewTicker(d)
		defer rt.Stop()
		reconcileC = rt.C
		log.Printf("periodic reconciliation every %s", d)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			syncOnce(ctx, c, shareDir, stateFile, state)
		case <-reconcileC:
			log.Printf("reconcile: re-verifying all %d known files against the store", len(state.Files))
			for name, e := range state.Files {
				e.Uploaded = false
				state.Files[name] = e
			}
			saveWatchState(stateFile, state)
		}
	}
}

func syncOnce(ctx context.Context, c client.Client, shareDir, stateFile string, state *watchState) {
	// Collect every file recursively (subfolders included). The key is the path
	// relative to the share with forward slashes, so it doubles as the object
	// key and preserves the folder structure in the bucket. Directories and the
	// watcher's own state file are skipped.
	present := map[string]os.FileInfo{}
	if err := filepath.WalkDir(shareDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil // skip an unreadable entry, keep walking
		}
		if d.IsDir() || path == stateFile || path == stateFile+".tmp" {
			return nil
		}
		rel, err := filepath.Rel(shareDir, path)
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		present[filepath.ToSlash(rel)] = info
		return nil
	}); err != nil {
		log.Printf("watch: walk %s: %v", shareDir, err)
		return
	}

	for name, info := range present {
		if time.Since(info.ModTime()) < time.Second {
			continue // still being written
		}
		prev, known := state.Files[name]
		sigSame := known && prev.ModUnix == info.ModTime().Unix() && prev.Size == info.Size()

		if sigSame && prev.Uploaded {
			continue // unchanged and already confirmed
		}
		if sigSame && !prev.Uploaded && prev.NextRetryUnix > time.Now().Unix() {
			continue // failed recently, honour the backoff
		}

		path := filepath.Join(shareDir, filepath.FromSlash(name))
		sha, err := hashFile(path)
		if err != nil {
			log.Printf("watch: hash %s: %v", name, err)
			continue
		}
		if known && prev.Uploaded && sha == prev.SHA256 {
			state.Files[name] = watchEntry{ModUnix: info.ModTime().Unix(), Size: info.Size(), SHA256: sha, Uploaded: true}
			saveWatchState(stateFile, state)
			continue
		}

		res, err := runTransfer(ctx, c, name, info)
		if err != nil {
			fails := prev.FailCount + 1
			backoff := time.Duration(30*minInt(fails, 10)) * time.Second // 30s..5min
			log.Printf("watch: transfer %s failed (attempt %d, retry in %s): %v", name, fails, backoff, err)
			state.Files[name] = watchEntry{
				ModUnix: info.ModTime().Unix(), Size: info.Size(), SHA256: sha,
				Uploaded: false, FailCount: fails, NextRetryUnix: time.Now().Add(backoff).Unix(),
			}
			saveWatchState(stateFile, state)
			continue
		}
		switch res.Action {
		case ActionUploaded:
			log.Printf("watch: %s -> version %d in %s (verified=%v)", name, res.Version, res.Bucket, res.Verified)
		case ActionAlreadyPresent:
			log.Printf("watch: %s already present centrally", name)
		}
		state.Files[name] = watchEntry{ModUnix: info.ModTime().Unix(), Size: info.Size(), SHA256: sha, Uploaded: true}
		saveWatchState(stateFile, state)
	}

	// Guard against a transient/partial walk (mount hiccup, first scan after a
	// restart): if it returned nothing but we expected files, do NOT archive.
	if len(present) == 0 && len(state.Files) > 0 {
		log.Printf("watch: empty listing but %d known files -- skipping deletion check this tick", len(state.Files))
		return
	}

	var deleted []string
	for name := range state.Files {
		if _, ok := present[name]; ok {
			continue
		}
		// Confirm the file is really gone with an explicit stat, so a file merely
		// missing from a glitchy listing is not falsely archived.
		if _, err := os.Stat(filepath.Join(shareDir, filepath.FromSlash(name))); err == nil {
			continue // still there
		}
		deleted = append(deleted, name)
	}
	for _, name := range deleted {
		res, err := runArchive(ctx, c, name)
		if err != nil {
			log.Printf("watch: archive %s failed: %v (will retry)", name, err)
			continue
		}
		if res.Action == ActionArchived {
			log.Printf("watch: %s deleted from share -> archived to %s", name, res.Bucket)
		} else {
			log.Printf("watch: %s deleted from share (no object to archive)", name)
		}
		delete(state.Files, name)
		saveWatchState(stateFile, state)
	}
}

func runTransfer(ctx context.Context, c client.Client, name string, info os.FileInfo) (TransferResult, error) {
	wfID := fmt.Sprintf("transfer-%s-%d-%d", name, info.ModTime().Unix(), info.Size())
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: wfID, TaskQueue: OrchestrationTaskQueue,
	}, TransferWorkflow, TransferInput{Filename: name})
	if err != nil {
		return TransferResult{}, err
	}
	var res TransferResult
	if err := run.Get(ctx, &res); err != nil {
		return TransferResult{}, err
	}
	return res, nil
}

func runArchive(ctx context.Context, c client.Client, name string) (TransferResult, error) {
	wfID := fmt.Sprintf("archive-%s-%d", name, time.Now().UnixNano())
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: wfID, TaskQueue: OrchestrationTaskQueue,
	}, ArchiveWorkflow, ArchiveInput{Filename: name})
	if err != nil {
		return TransferResult{}, err
	}
	var res TransferResult
	if err := run.Get(ctx, &res); err != nil {
		return TransferResult{}, err
	}
	return res, nil
}

func loadWatchState(path string) *watchState {
	s := &watchState{Files: map[string]watchEntry{}}
	data, err := os.ReadFile(path)
	if err != nil {
		return s
	}
	if err := json.Unmarshal(data, s); err != nil || s.Files == nil {
		return &watchState{Files: map[string]watchEntry{}}
	}
	// Do NOT trust "uploaded" across restarts. Re-verify against the store on
	// startup, so anything that is missing after a reset/drift gets re-uploaded.
	// mtime/size/sha are kept so unchanged, still-present files are confirmed
	// cheaply (one HEAD each) without re-uploading.
	for name, e := range s.Files {
		e.Uploaded = false
		e.FailCount = 0
		e.NextRetryUnix = 0
		s.Files[name] = e
	}
	return s
}

func saveWatchState(path string, s *watchState) {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return
	}
	if dir := filepath.Dir(path); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		log.Printf("watch: cannot write state %s: %v", path, err)
		return
	}
	_ = os.Rename(tmp, path)
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

func loadAWSConfig(ctx context.Context) (aws.Config, error) {
	return awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(getenv("AWS_REGION", "us-east-1")),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), "",
		)),
	)
}

func s3ClientFor(cfg aws.Config, endpoint string) *s3.Client {
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func defaultStateFile() string {
	if dir, err := os.UserConfigDir(); err == nil {
		return filepath.Join(dir, "temporal-file-agent", "watcher-state.json")
	}
	return filepath.Join(os.TempDir(), "temporal-file-agent-watcher-state.json")
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
