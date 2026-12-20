package batch

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Mic92/gitea-mq/internal/forge"
)

// Squash-each stacks: a stack is tested as one replayed commit per member,
// which is what the forge's stack merge with squash lands (one commit per
// member, every member marked merged).

// buildStackLinear builds the stack's batch branch as one commit per member,
// bottom first, each from the member below's head. The stack top is the
// batch's only entry, so the members' outcome is reported as its step.
func (e *Engine) buildStackLinear(ctx context.Context, base string, members []forge.StackPR, branch string) (string, []forge.MergeStep, error) {
	lb, ok := e.Forge.(forge.LinearBuilder)
	if !ok {
		return "", nil, fmt.Errorf("%w (%s)", ErrNoLinearBuilder, e.Forge.Kind())
	}
	picks := make([]forge.Pick, len(members))
	for i, m := range members {
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, m.Number)
		if err != nil {
			return "", nil, fmt.Errorf("read stack member #%d: %w", m.Number, err)
		}
		picks[i] = forge.Pick{Head: m.HeadSHA, Number: m.Number, Title: pr.Title}
		if i > 0 {
			picks[i].Since = members[i-1].HeadSHA
		}
	}
	tip, steps, err := lb.BuildLinear(ctx, e.Owner, e.Repo, base, picks, branch)
	if err != nil {
		return "", nil, err
	}
	var top forge.MergeStep
	for i, s := range steps {
		switch {
		case s.Conflict && !top.Conflict && top.Err == nil:
			top.Conflict = true
			slog.Info("stack member conflicts in the replay", "pr", members[i].Number)
		case s.Err != nil && top.Err == nil:
			top = forge.MergeStep{Err: fmt.Errorf("stack member #%d: %w", members[i].Number, s.Err)}
		}
	}
	if top.Conflict || top.Err != nil {
		tip = ""
	}
	return tip, []forge.MergeStep{top}, nil
}
