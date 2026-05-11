package grpc

import (
	"context"
	"time"

	priorityv1 "github.com/dqms/priority-engine/gen/priority/v1"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
)

type PriorityClient struct {
	client  priorityv1.PriorityEngineClient
	timeout time.Duration
}

func NewPriorityClient(addr string) (*PriorityClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &PriorityClient{
		client:  priorityv1.NewPriorityEngineClient(conn),
		timeout: 50 * time.Millisecond,
	}, nil
}

type ScoreRequest struct {
	TenantID  string
	QueueID   string
	Vertical  string
	BaseScore float64
	Metadata  map[string]interface{}
	JoinedAt  time.Time
}

type ScoreResult struct {
	Score        float64
	RuleSetID    string
	AppliedRules []string
	Fallback     bool
}

func (c *PriorityClient) Score(ctx context.Context, req ScoreRequest) ScoreResult {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	meta, _ := structpb.NewStruct(req.Metadata)
	resp, err := c.client.Score(ctx, &priorityv1.ScoreRequest{
		TenantId:  req.TenantID,
		QueueId:   req.QueueID,
		Vertical:  req.Vertical,
		BaseScore: req.BaseScore,
		Metadata:  meta,
		JoinedAt:  req.JoinedAt.Format(time.RFC3339),
	})
	if err != nil {
		log.Warn().Err(err).Str("tenantId", req.TenantID).Msg("priority engine unavailable, using base score")
		return ScoreResult{Score: req.BaseScore, Fallback: true}
	}
	return ScoreResult{
		Score:        resp.Score,
		RuleSetID:    resp.RuleSetId,
		AppliedRules: resp.AppliedRules,
	}
}

type BatchItem struct {
	TokenID string
	Req     ScoreRequest
}

func (c *PriorityClient) ScoreBatch(ctx context.Context, items []BatchItem) []ScoreResult {
	protoItems := make([]*priorityv1.BatchItem, len(items))
	for i, item := range items {
		meta, _ := structpb.NewStruct(item.Req.Metadata)
		protoItems[i] = &priorityv1.BatchItem{
			TokenId: item.TokenID,
			Req: &priorityv1.ScoreRequest{
				TenantId:  item.Req.TenantID,
				QueueId:   item.Req.QueueID,
				BaseScore: item.Req.BaseScore,
				Metadata:  meta,
				JoinedAt:  item.Req.JoinedAt.Format(time.RFC3339),
			},
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	resp, err := c.client.ScoreBatch(ctx, &priorityv1.ScoreBatchRequest{Items: protoItems})
	if err != nil {
		log.Warn().Err(err).Msg("score batch failed, returning base scores")
		results := make([]ScoreResult, len(items))
		for i, item := range items {
			results[i] = ScoreResult{Score: item.Req.BaseScore, Fallback: true}
		}
		return results
	}

	results := make([]ScoreResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = ScoreResult{Score: r.Score}
	}
	return results
}
