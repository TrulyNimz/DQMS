package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	grpcclient "github.com/dqms/queue-engine/internal/grpc"
	"github.com/dqms/queue-engine/internal/kafka"
	"github.com/dqms/queue-engine/internal/model"
	"github.com/dqms/queue-engine/internal/repository"
	"github.com/google/uuid"
)

var validTransitions = map[model.TokenStatus][]model.TokenStatus{
	model.StatusWaiting: {model.StatusCalled, model.StatusCancelled},
	model.StatusCalled:  {model.StatusServing, model.StatusNoShow, model.StatusCancelled},
	model.StatusServing: {model.StatusServed},
}

func ValidateTransition(from, to model.TokenStatus) error {
	allowed, ok := validTransitions[from]
	if !ok {
		return fmt.Errorf("INVALID_STATUS_TRANSITION: %s has no allowed transitions", from)
	}
	for _, a := range allowed {
		if a == to {
			return nil
		}
	}
	return fmt.Errorf("INVALID_STATUS_TRANSITION: %s → %s not allowed", from, to)
}

type QueueService struct {
	tokenRepo *repository.TokenRepository
	redisRepo *repository.RedisRepository
	priority  *grpcclient.PriorityClient
	producer  *kafka.Producer
	baseScore float64
	noShowTTL time.Duration
}

func New(
	tokenRepo *repository.TokenRepository,
	redisRepo *repository.RedisRepository,
	priority *grpcclient.PriorityClient,
	producer *kafka.Producer,
	baseScore float64,
	noShowGraceSecs int,
) *QueueService {
	return &QueueService{
		tokenRepo: tokenRepo,
		redisRepo: redisRepo,
		priority:  priority,
		producer:  producer,
		baseScore: baseScore,
		noShowTTL: time.Duration(noShowGraceSecs) * time.Second,
	}
}

type JoinRequest struct {
	QueueID     uuid.UUID
	BranchID    uuid.UUID
	TenantID    uuid.UUID
	Vertical    string
	Channel     model.TokenChannel
	CustomerRef string
	Metadata    json.RawMessage
}

func (s *QueueService) Join(ctx context.Context, req JoinRequest) (*model.Token, error) {
	seq, err := s.redisRepo.NextTokenNumber(ctx, req.TenantID, req.QueueID)
	if err != nil {
		return nil, fmt.Errorf("next token number: %w", err)
	}
	tokenNumber := fmt.Sprintf("T-%03d", seq)

	var score float64
	if s.priority != nil {
		var metadata map[string]interface{}
		json.Unmarshal(req.Metadata, &metadata)
		result := s.priority.Score(ctx, grpcclient.ScoreRequest{
			TenantID:  req.TenantID.String(),
			QueueID:   req.QueueID.String(),
			Vertical:  req.Vertical,
			BaseScore: s.baseScore,
			Metadata:  metadata,
			JoinedAt:  time.Now(),
		})
		score = result.Score
	} else {
		score = s.baseScore
	}

	token := &model.Token{
		ID:            uuid.New(),
		QueueID:       req.QueueID,
		BranchID:      req.BranchID,
		TenantID:      req.TenantID,
		TokenNumber:   tokenNumber,
		Channel:       req.Channel,
		Status:        model.StatusWaiting,
		PriorityScore: score,
		CustomerRef:   req.CustomerRef,
		Metadata:      req.Metadata,
		JoinedAt:      time.Now(),
	}
	if err := s.tokenRepo.Create(ctx, token); err != nil {
		return nil, fmt.Errorf("create token: %w", err)
	}

	if err := s.redisRepo.AddToQueue(ctx, req.TenantID, req.QueueID, token.ID, score); err != nil {
		return nil, fmt.Errorf("add to queue: %w", err)
	}

	depth, _ := s.redisRepo.QueueDepth(ctx, req.TenantID, req.QueueID)
	avgSecs := s.redisRepo.GetAvgServiceSecs(ctx, req.TenantID, req.BranchID)
	token.EstimatedWaitMinutes = int((float64(depth) / 1) * avgSecs / 60)

	payload, _ := json.Marshal(map[string]interface{}{
		"tokenNumber": token.TokenNumber,
		"channel":     token.Channel,
		"score":       score,
		"ewt":         token.EstimatedWaitMinutes,
	})
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     "TOKEN_ISSUED",
		TenantID: req.TenantID.String(),
		BranchID: req.BranchID.String(),
		QueueID:  req.QueueID.String(),
		TokenID:  token.ID.String(),
		Payload:  payload,
	})

	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:%s:events", req.TenantID, req.BranchID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_ISSUED", "tokenId": token.ID, "queueDepth": depth,
		})),
	)

	return token, nil
}

type CallNextRequest struct {
	QueueID   uuid.UUID
	BranchID  uuid.UUID
	TenantID  uuid.UUID
	CounterID uuid.UUID
	AgentID   *uuid.UUID
}

func (s *QueueService) CallNext(ctx context.Context, req CallNextRequest) (*model.Token, error) {
	tokenID, err := s.redisRepo.PopHighestPriority(ctx, req.TenantID, req.QueueID)
	if err != nil {
		return nil, fmt.Errorf("QUEUE_EMPTY: %w", err)
	}

	now := time.Now()
	if err := s.tokenRepo.UpdateStatus(ctx, tokenID, model.StatusCalled, &now, nil); err != nil {
		return nil, fmt.Errorf("update status: %w", err)
	}

	token, _ := s.tokenRepo.GetByID(ctx, tokenID)
	s.redisRepo.SetCallDeadline(ctx, req.TenantID, tokenID, s.noShowTTL)

	payload, _ := json.Marshal(map[string]interface{}{
		"tokenNumber": token.TokenNumber,
		"counterId":   req.CounterID,
		"agentId":     req.AgentID,
	})
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     "TOKEN_CALLED",
		TenantID: req.TenantID.String(),
		BranchID: req.BranchID.String(),
		QueueID:  req.QueueID.String(),
		TokenID:  tokenID.String(),
		Payload:  payload,
	})
	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:%s:events", req.TenantID, req.BranchID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_CALLED", "tokenId": tokenID,
			"tokenNumber": token.TokenNumber, "counterId": req.CounterID,
		})),
	)
	s.redisRepo.PublishEvent(ctx,
		fmt.Sprintf("%s:token:%s:events", req.TenantID, tokenID),
		must(json.Marshal(map[string]interface{}{
			"type": "TOKEN_CALLED", "counterId": req.CounterID,
		})),
	)

	return token, nil
}

func (s *QueueService) UpdateStatus(ctx context.Context, tokenID uuid.UUID, status model.TokenStatus) (*model.Token, error) {
	token, err := s.tokenRepo.GetByID(ctx, tokenID)
	if err != nil {
		return nil, fmt.Errorf("TOKEN_NOT_FOUND")
	}
	if err := ValidateTransition(token.Status, status); err != nil {
		return nil, err
	}

	now := time.Now()
	switch status {
	case model.StatusServing:
		s.tokenRepo.UpdateStatus(ctx, tokenID, status, nil, &now)
		s.redisRepo.DeleteCallDeadline(ctx, token.TenantID, tokenID)
	case model.StatusServed:
		s.tokenRepo.UpdateServed(ctx, tokenID, now)
		if token.ServeStartAt != nil {
			duration := now.Sub(*token.ServeStartAt).Seconds()
			s.redisRepo.UpdateAvgServiceSecs(ctx, token.TenantID, token.BranchID, duration)
		}
	case model.StatusNoShow:
		s.tokenRepo.UpdateStatus(ctx, tokenID, status, nil, nil)
	case model.StatusCancelled:
		s.tokenRepo.Cancel(ctx, tokenID)
		s.redisRepo.RemoveFromQueue(ctx, token.TenantID, token.QueueID, tokenID)
	}

	eventType := "TOKEN_" + string(status)
	go s.producer.Publish(context.Background(), kafka.Event{
		Type:     eventType,
		TenantID: token.TenantID.String(),
		BranchID: token.BranchID.String(),
		QueueID:  token.QueueID.String(),
		TokenID:  tokenID.String(),
		Payload:  []byte("{}"),
	})

	token.Status = status
	return token, nil
}

func (s *QueueService) GetTokenWithEWT(ctx context.Context, tokenID uuid.UUID) (*model.Token, error) {
	token, err := s.tokenRepo.GetByID(ctx, tokenID)
	if err != nil {
		return nil, fmt.Errorf("TOKEN_NOT_FOUND")
	}
	if token.Status == model.StatusWaiting {
		pos, err := s.redisRepo.GetPosition(ctx, token.TenantID, token.QueueID, tokenID)
		if err == nil {
			token.Position = pos
			avgSecs := s.redisRepo.GetAvgServiceSecs(ctx, token.TenantID, token.BranchID)
			token.EstimatedWaitMinutes = int(float64(pos) * avgSecs / 60)
		}
	}
	return token, nil
}

func must(b []byte, _ error) []byte { return b }
