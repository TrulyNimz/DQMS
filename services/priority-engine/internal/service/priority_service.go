package service

import (
	"context"

	"github.com/dqms/priority-engine/internal/cache"
	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
	"github.com/google/uuid"
)

type PriorityService struct {
	cache     *cache.RuleCache
	evaluator *evaluator.Evaluator
}

func New(c *cache.RuleCache, ev *evaluator.Evaluator) *PriorityService {
	return &PriorityService{cache: c, evaluator: ev}
}

func (s *PriorityService) Score(ctx context.Context, input model.ScoreInput) (model.ScoreOutput, error) {
	tenantID, err := uuid.Parse(input.TenantID)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}
	queueID, err := uuid.Parse(input.QueueID)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}

	rs, err := s.cache.Get(ctx, tenantID, queueID)
	if err != nil {
		// Fallback to base score — cache miss or no rule set configured
		return model.ScoreOutput{Score: input.BaseScore, AppliedRules: []string{"fallback:no_rule_set"}}, nil
	}

	out, err := s.evaluator.Evaluate(rs, input)
	if err != nil {
		return model.ScoreOutput{Score: input.BaseScore}, nil
	}
	return out, nil
}

func (s *PriorityService) ScoreBatch(ctx context.Context, inputs []model.ScoreInput) ([]model.ScoreOutput, error) {
	results := make([]model.ScoreOutput, len(inputs))
	for i, inp := range inputs {
		out, _ := s.Score(ctx, inp)
		results[i] = out
	}
	return results, nil
}
