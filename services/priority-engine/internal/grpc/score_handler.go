package grpchandler

import (
	"context"
	"time"

	priorityv1 "github.com/dqms/priority-engine/gen/priority/v1"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/dqms/priority-engine/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ScoreHandler struct {
	priorityv1.UnimplementedPriorityEngineServer
	svc *service.PriorityService
}

func NewScoreHandler(svc *service.PriorityService) *ScoreHandler {
	return &ScoreHandler{svc: svc}
}

func (h *ScoreHandler) Score(ctx context.Context, req *priorityv1.ScoreRequest) (*priorityv1.ScoreResponse, error) {
	joinedAt := time.Now()
	if req.JoinedAt != "" {
		if t, err := time.Parse(time.RFC3339, req.JoinedAt); err == nil {
			joinedAt = t
		}
	}

	metadata := make(map[string]interface{})
	if req.Metadata != nil {
		for k, v := range req.Metadata.AsMap() {
			metadata[k] = v
		}
	}

	out, err := h.svc.Score(ctx, model.ScoreInput{
		TenantID:  req.TenantId,
		QueueID:   req.QueueId,
		Vertical:  req.Vertical,
		BaseScore: req.BaseScore,
		Metadata:  metadata,
		JoinedAt:  joinedAt,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "scoring failed: %v", err)
	}

	return &priorityv1.ScoreResponse{
		Score:        out.Score,
		RuleSetId:    out.RuleSetID,
		AppliedRules: out.AppliedRules,
	}, nil
}

func (h *ScoreHandler) ScoreBatch(ctx context.Context, req *priorityv1.ScoreBatchRequest) (*priorityv1.ScoreBatchResponse, error) {
	results := make([]*priorityv1.BatchResult, 0, len(req.Items))
	for _, item := range req.Items {
		var score float64
		resp, err := h.Score(ctx, item.Req)
		if err != nil {
			score = item.Req.BaseScore
		} else {
			score = resp.Score
		}
		results = append(results, &priorityv1.BatchResult{
			TokenId: item.TokenId,
			Score:   score,
		})
	}
	return &priorityv1.ScoreBatchResponse{Results: results}, nil
}

func (h *ScoreHandler) Health(ctx context.Context, _ *priorityv1.HealthRequest) (*priorityv1.HealthResponse, error) {
	return &priorityv1.HealthResponse{Ok: true}, nil
}
