package multicaclient

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Only issue and chat runs offer the capability, and only the response
// commits it.
func TestStartTaskNegotiatesSupplements(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()
	offer := []any{"task-supplement-v1"}

	issue := Task{TaskID: "task-issue", Kind: KindIssue}
	require.NoError(t, c.StartTask(ctx, &issue))
	require.False(t, issue.SupplementCapable, "an offer the server did not commit")

	fx.startSupplement = true
	chat := Task{TaskID: "task-chat", Kind: KindChat}
	squad := Task{TaskID: "task-squad", Kind: KindSquad}
	require.NoError(t, c.StartTask(ctx, &chat))
	require.NoError(t, c.StartTask(ctx, &squad))
	require.True(t, chat.SupplementCapable)
	require.False(t, squad.SupplementCapable)

	require.Equal(t, offer, fx.startBodies["task-issue"]["capabilities"])
	require.Equal(t, offer, fx.startBodies["task-chat"]["capabilities"])
	require.NotContains(t, fx.startBodies["task-squad"], "capabilities")
}

func TestClaimLoopHandsNegotiatedTask(t *testing.T) {
	fx, c := newTestClient(t)
	claim := taskClaim("run-1")
	fx.claimQueue = []map[string]any{claim}
	fx.startSupplement = true
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c)

	require.True(t, recv(t, handled).SupplementCapable)
}

func TestClaimSupplement(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()
	task := Task{TaskID: "task-1"}
	fx.supplementQueue = []map[string]any{{
		"comment_id": "c-1", "author_type": "member", "author_name": "Ada", "content": "also fix the docs",
	}}

	s, err := c.ClaimSupplement(ctx, task)
	require.NoError(t, err)
	require.Equal(t, &Supplement{CommentID: "c-1", AuthorType: "member", AuthorName: "Ada", Content: "also fix the docs"}, s)

	s, err = c.ClaimSupplement(ctx, task)
	require.NoError(t, err)
	require.Nil(t, s, "an empty object means none is pending")
	require.Equal(t, map[string]any{"capabilities": []any{"task-supplement-author-v1"}}, fx.supplementClaims[0])

	for _, status := range []int{http.StatusNotFound, http.StatusPreconditionFailed} {
		fx.supplementStatus = status
		_, err = c.ClaimSupplement(ctx, task)
		require.True(t, IsSupplementsUnavailable(err))
		require.NotContains(t, err.Error(), "boom secret")
	}
	fx.supplementStatus = http.StatusInternalServerError
	_, err = c.ClaimSupplement(ctx, task)
	require.Error(t, err)
	require.False(t, IsSupplementsUnavailable(err))
}

func TestAckSupplement(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()
	task := Task{TaskID: "task-1"}

	require.NoError(t, c.AckSupplement(ctx, task, "c-1", true, ""))
	require.NoError(t, c.AckSupplement(ctx, task, "c-2", false, SupplementTurnEnded))
	require.Equal(t, map[string]any{"delivered": true}, fx.supplementAcks["c-1"])
	require.Equal(t, map[string]any{"delivered": false, "error": "turn_ended"}, fx.supplementAcks["c-2"])
}
