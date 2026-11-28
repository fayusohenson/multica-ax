package orchestrator

import (
	"cmp"

	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// kindPolicy is how the bridge treats one Multica run kind.
type kindPolicy struct {
	// ownsIssue moves a todo or backlog issue to in_progress at start and to
	// in_review at finalize; a recovered run has no task credential for the
	// move and posts a notice instead.
	ownsIssue bool
	// entity is the AX entity type, the second segment of every task name.
	// Changing one renames, and so orphans, every task of that kind.
	entity string
	// entityID is the Multica entity the task is named after. Named tasks
	// match Multica's resume keys, so follow-ups resume them.
	entityID func(multicaclient.Task) string
	// perAgent adds the agent to the task name: agents share the entity.
	perAgent bool
	// labelKey is the task label naming the entity.
	labelKey string
	// perRun tasks are named after the run and never resume prior state.
	perRun bool
	// hydrate re-reads the issue before journaling, for its revision marker.
	hydrate bool
	// delegates posts the squad leader's delegation comment and evaluation
	// at finalize. Neither endpoint deduplicates, so a recovered run fails
	// rather than replay them.
	delegates bool
	// artifacts delivers the files the turn's tools returned as attachments.
	artifacts bool
	// noBootstrap skips the repository clone: the run only files an issue.
	noBootstrap bool
}

const taskLabel = "multica.io/task"

var kinds = map[string]kindPolicy{
	multicaclient.KindIssue: {
		entity: "issue", entityID: issueEntity, perAgent: true, labelKey: "multica.io/issue",
		hydrate: true, ownsIssue: true,
	},
	multicaclient.KindDoc: {
		entity: "doc", entityID: func(t multicaclient.Task) string { return t.DocID }, perAgent: true, labelKey: "multica.io/doc",
	},
	multicaclient.KindChat: {
		entity:   "chat",
		entityID: func(t multicaclient.Task) string { return cmp.Or(t.ChatSessionID, t.TaskID) },
		labelKey: "multica.io/chat-session", artifacts: true,
	},
	multicaclient.KindSquad: {
		entity: "squad", entityID: runEntity, labelKey: taskLabel, perRun: true, delegates: true,
	},
	multicaclient.KindQuickCreate: {
		entity: "quick-create", entityID: runEntity, labelKey: taskLabel, perRun: true, noBootstrap: true,
	},
	multicaclient.KindAutopilot: {
		entity: "autopilot", entityID: runEntity, labelKey: taskLabel, perRun: true,
	},
}

// kindOf returns kind's policy. TaskNameFor rejects an unknown kind before
// anything is journaled, so every later lookup is of a known kind.
func kindOf(kind string) kindPolicy { return kinds[kind] }

func issueEntity(t multicaclient.Task) string { return cmp.Or(t.IssueID, t.TaskID) }

func runEntity(t multicaclient.Task) string { return t.TaskID }
