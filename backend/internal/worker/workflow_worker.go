package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/riverqueue/river"

	"github.com/Anandharajan0/customer-sync-engine/internal/jobs"
	"github.com/Anandharajan0/customer-sync-engine/internal/observability"
	"github.com/Anandharajan0/customer-sync-engine/internal/workflow"
)

// DispatchWorkflowStepWorker executes durable workflow steps asynchronously via River Queue.
type DispatchWorkflowStepWorker struct {
	river.WorkerDefaults[jobs.DispatchWorkflowStepArgs]
	engine *workflow.Engine
	logger *slog.Logger
}

// NewDispatchWorkflowStepWorker constructs a River worker for workflow step dispatch.
func NewDispatchWorkflowStepWorker(engine *workflow.Engine, logger *slog.Logger) *DispatchWorkflowStepWorker {
	return &DispatchWorkflowStepWorker{
		engine: engine,
		logger: logger,
	}
}

func (w *DispatchWorkflowStepWorker) Work(ctx context.Context, job *river.Job[jobs.DispatchWorkflowStepArgs]) error {
	args := job.Args
	ctx = observability.WithTraceID(ctx, args.TraceID)

	err := w.engine.DispatchStep(ctx, args.TenantID, args.ExecutionID, args.TargetURL)
	if err == nil {
		return nil
	}
	if errors.Is(err, workflow.ErrRetriesExhausted) {
		return river.JobCancel(err)
	}
	if errors.Is(err, workflow.ErrStepAlreadyRunning) {
		return river.JobSnooze(100 * time.Millisecond)
	}
	return err
}
