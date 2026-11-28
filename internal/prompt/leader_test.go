package prompt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseLeaderTurn(t *testing.T) {
	cases := []struct {
		name           string
		text           string
		wantOutcome    string
		wantReason     string
		wantDelegation string
		wantErrSubstr  string
	}{
		{
			name:           "formatted action",
			text:           "OUTCOME: action\nREASON: Bob owns the API\n[@Bob](mention://agent/bob) please fix the handler.",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "[@Bob](mention://agent/bob) please fix the handler.",
		},
		{
			name:           "case-insensitive labels and value",
			text:           "outcome: ACTION\nreason: Bob owns the API\n[@Bob](mention://agent/bob) please fix the handler.",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "[@Bob](mention://agent/bob) please fix the handler.",
		},
		{
			name:           "bold labels and no_action drops the comment",
			text:           "**OUTCOME:** no_action\n**REASON:** progress update only\nNothing to do.",
			wantOutcome:    "no_action",
			wantReason:     "progress update only",
			wantDelegation: "",
		},
		{
			name:           "later REASON line stays in the comment",
			text:           "OUTCOME: action\nREASON: Bob owns the API\nDelegating now.\nREASON: this line must not win",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "Delegating now.\nREASON: this line must not win",
		},
		{
			name:           "missing OUTCOME treats the whole text as an action",
			text:           "I delegated this to Bob.\n[@Bob](mention://agent/bob) take it.",
			wantOutcome:    "action",
			wantDelegation: "I delegated this to Bob.\n[@Bob](mention://agent/bob) take it.",
		},
		{
			name:           "failed with reason",
			text:           "OUTCOME: failed\nREASON: no eligible member\nNobody can take this.",
			wantOutcome:    "failed",
			wantReason:     "no eligible member",
			wantDelegation: "Nobody can take this.",
		},
		{
			name:          "action without a comment",
			text:          "OUTCOME: action\nREASON: Bob owns the API",
			wantOutcome:   "action",
			wantReason:    "Bob owns the API",
			wantErrSubstr: "delegation comment",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval, delegation, err := ParseLeaderTurn(tc.text)
			if tc.wantErrSubstr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.wantErrSubstr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantOutcome, eval.Outcome)
			require.Equal(t, tc.wantReason, eval.Reason)
			require.Equal(t, tc.wantDelegation, delegation)
		})
	}
}
