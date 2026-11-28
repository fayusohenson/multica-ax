package prompt

import (
	"errors"
	"regexp"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// leaderBridgeNote mirrors the upstream bridge note: a squad leader has no
// Multica CLI, so the bridge delivers its OUTCOME/REASON header.
const leaderBridgeNote = "Squad leader on the Multica AX bridge: this session has no Multica CLI. " +
	"Never run `multica` commands; the bridge performs the delegation comment and the " +
	"evaluation record from the Squad Operating Protocol for you. Do not change code or " +
	"open pull requests. End your turn with a final message in exactly this form:\n\n" +
	"OUTCOME: action | no_action | failed\n" +
	"REASON: <one short line>\n" +
	"<the comment body to post on the issue, using the exact mention markdown from the " +
	"Squad Roster; leave it empty for no_action>"

// Squad leader turn grammar, matching the upstream parser: case-insensitive,
// leading whitespace allowed, Markdown emphasis tolerated.
var (
	leaderOutcomeLine = regexp.MustCompile(`(?im)^\s*\**OUTCOME\**\s*:\s*\**\s*(action|no_action|failed)\b.*$`)
	leaderReasonLine  = regexp.MustCompile(`(?im)^\s*\**REASON\**\s*:\s*\**\s*(.*)$`)
)

var errDelegationCommentMissing = errors.New("the squad leader reported action without a delegation comment")

// ParseLeaderTurn parses a squad leader's final message into the evaluation
// and the delegation comment. Without an OUTCOME line the whole text is an
// action delegation, as upstream does. A REASON line counts only when nothing
// but whitespace separates it from the OUTCOME line. no_action never carries a
// comment, and an action without one is an error.
func ParseLeaderTurn(finalText string) (multicaclient.Evaluation, string, error) {
	m := leaderOutcomeLine.FindStringSubmatchIndex(finalText)
	if m == nil {
		delegation := strings.TrimSpace(finalText)
		if delegation == "" {
			return multicaclient.Evaluation{Outcome: multicaclient.OutcomeAction}, "", errDelegationCommentMissing
		}
		return multicaclient.Evaluation{Outcome: multicaclient.OutcomeAction}, delegation, nil
	}

	eval := multicaclient.Evaluation{Outcome: strings.ToLower(finalText[m[2]:m[3]])}
	rest := finalText[m[1]:]
	afterOutcome := strings.TrimLeft(rest, " \t\r\n")
	if rm := leaderReasonLine.FindStringSubmatchIndex(afterOutcome); rm != nil && rm[0] == 0 {
		eval.Reason = strings.TrimSpace(strings.Trim(strings.TrimSpace(afterOutcome[rm[2]:rm[3]]), "*"))
		rest = afterOutcome[rm[1]:]
	}

	delegation := strings.TrimSpace(rest)
	if eval.Outcome == multicaclient.OutcomeNoAction {
		delegation = ""
	}
	if eval.Outcome == multicaclient.OutcomeAction && delegation == "" {
		return eval, "", errDelegationCommentMissing
	}
	return eval, delegation, nil
}
