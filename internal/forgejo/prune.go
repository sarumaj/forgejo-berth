// SPDX-License-Identifier: GPL-3.0-or-later

package forgejo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

var _ broker.RunPruner = (*Client)(nil)

// pruneRunPages caps how many newest pages of a branch's workflow runs HasNewerRun scans.
const pruneRunPages = 5

func repoPath(repo string) (string, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return "", fmt.Errorf("%q is not a repository", repo)
	}
	return fmt.Sprintf("/repos/%s/%s", url.PathEscape(owner), url.PathEscape(name)), nil
}

// Run returns a workflow run's metadata used to tell whether a waiting run is obsolete.
// A 404 is returned as found=false, nil error.
func (c *Client) Run(ctx context.Context, repo string, id int64) (broker.Run, bool, error) {
	base, err := repoPath(repo)
	if err != nil || id <= 0 {
		return broker.Run{}, false, fmt.Errorf("run %d of %q: not a repository's run", id, repo)
	}
	data, err := c.call(ctx, http.MethodGet, fmt.Sprintf("%s/actions/runs/%d", base, id), c.admin, nil)
	var h *HTTPError
	if errors.As(err, &h) && h.Status == http.StatusNotFound {
		return broker.Run{}, false, nil
	}
	if err != nil {
		return broker.Run{}, false, err
	}
	var r struct {
		ID           int64  `json:"id"`
		IndexInRepo  int64  `json:"index_in_repo"`
		WorkflowID   string `json:"workflow_id"`
		Event        string `json:"event"`
		TriggerEvent string `json:"trigger_event"`
		PrettyRef    string `json:"prettyref"`
		CommitSHA    string `json:"commit_sha"`
		RefDeleted   bool   `json:"is_ref_deleted"`
		Status       string `json:"status"`
		HTMLURL      string `json:"html_url"`
		EventPayload string `json:"event_payload"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return broker.Run{}, false, fmt.Errorf("run %d of %s: %w", id, repo, err)
	}
	ev := r.Event
	if ev == "" {
		ev = r.TriggerEvent
	}
	var payload struct {
		Ref    string `json:"ref"`
		Number int64  `json:"number"`
	}
	if r.EventPayload != "" {
		_ = json.Unmarshal([]byte(r.EventPayload), &payload)
	}
	var branch string
	if b, ok := strings.CutPrefix(payload.Ref, "refs/heads/"); ok {
		branch = b
	}
	ref := gitRef(r.PrettyRef)
	if strings.HasPrefix(payload.Ref, "refs/heads/") || strings.HasPrefix(payload.Ref, "refs/tags/") {
		ref = payload.Ref
	}
	var prNumber int64
	if raw, ok := strings.CutPrefix(r.PrettyRef, "#"); ok {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			prNumber = n
		}
	}
	if prNumber == 0 && payload.Number > 0 {
		prNumber = payload.Number
	}
	if r.ID == 0 {
		r.ID = id
	}
	return broker.Run{
		ID:         r.ID,
		RunNumber:  r.IndexInRepo,
		WorkflowID: r.WorkflowID,
		Event:      ev,
		PRNumber:   prNumber,
		Branch:     branch,
		Ref:        ref,
		CommitSHA:  r.CommitSHA,
		RefDeleted: r.RefDeleted,
		Status:     r.Status,
		URL:        web(r.HTMLURL),
	}, true, nil
}

// gitRef is the git ref of Forgejo's short name of a run's ref (prettyref, a task's
// head_branch): a pull request's "#12" is refs/pull/12/head; a branch's or a tag's name is
// kept as it is, as the name alone does not tell which it is.
func gitRef(pretty string) string {
	if raw, ok := strings.CutPrefix(pretty, "#"); ok {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			return fmt.Sprintf("refs/pull/%d/head", n)
		}
	}
	return pretty
}

// PullRequest returns a pull request's state and head commit. A 404 is found=false, nil.
func (c *Client) PullRequest(ctx context.Context, repo string, number int64) (broker.PullRequest, bool, error) {
	base, err := repoPath(repo)
	if err != nil || number <= 0 {
		return broker.PullRequest{}, false, fmt.Errorf("pull request %d of %q: not a repository's pull request", number, repo)
	}
	data, err := c.call(ctx, http.MethodGet, fmt.Sprintf("%s/pulls/%d", base, number), c.admin, nil)
	var h *HTTPError
	if errors.As(err, &h) && h.Status == http.StatusNotFound {
		return broker.PullRequest{}, false, nil
	}
	if err != nil {
		return broker.PullRequest{}, false, err
	}
	var pr struct {
		State string `json:"state"`
		Head  struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	if err := json.Unmarshal(data, &pr); err != nil {
		return broker.PullRequest{}, false, fmt.Errorf("pull request %d of %s: %w", number, repo, err)
	}
	return broker.PullRequest{State: pr.State, HeadSHA: pr.Head.SHA}, true, nil
}

// BranchExists reports whether the branch currently exists in the repository. Only an HTTP
// 404 returns (false, nil); other failures return an error so transient faults never trigger
// a cancellation.
func (c *Client) BranchExists(ctx context.Context, repo, branch string) (bool, error) {
	base, err := repoPath(repo)
	if err != nil || branch == "" {
		return false, fmt.Errorf("branch %q of %q: not a repository's branch", branch, repo)
	}
	_, err = c.call(ctx, http.MethodGet, fmt.Sprintf("%s/branches/%s", base, url.PathEscape(branch)), c.admin, nil)
	var h *HTTPError
	if errors.As(err, &h) && h.Status == http.StatusNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// HasNewerRun reports whether a newer non-cancelled push run of the same workflow already
// exists on the run's branch.
func (c *Client) HasNewerRun(ctx context.Context, repo string, run broker.Run) (bool, error) {
	base, err := repoPath(repo)
	if err != nil || run.ID <= 0 || run.Branch == "" || run.WorkflowID == "" {
		return false, fmt.Errorf("run %d of %q: missing branch or workflow", run.ID, repo)
	}
	path := fmt.Sprintf("%s/actions/runs?event=push&branch=%s", base, url.QueryEscape(run.Branch))
	for p := 1; p <= pruneRunPages; p++ {
		data, err := c.call(ctx, http.MethodGet, fmt.Sprintf("%s&page=%d&limit=%d", path, p, page), c.admin, nil)
		var h *HTTPError
		if errors.As(err, &h) && h.Status == http.StatusNotFound {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		list := records(data, "workflow_runs")
		oldest := int64(0)
		for _, r := range list {
			id := number(r["id"])
			if id == 0 {
				continue
			}
			if oldest == 0 || id < oldest {
				oldest = id
			}
			ev := text(r["event"])
			if ev == "" {
				ev = text(r["trigger_event"])
			}
			if id > run.ID && text(r["workflow_id"]) == run.WorkflowID && ev == "push" &&
				text(r["prettyref"]) == run.Branch && text(r["status"]) != "cancelled" {
				return true, nil
			}
		}
		if len(list) < page || (oldest != 0 && oldest <= run.ID) {
			return false, nil
		}
	}
	return false, nil
}

// CancelRun cancels a workflow run in Forgejo; a run already deleted (404) is fine.
func (c *Client) CancelRun(ctx context.Context, repo string, id int64) error {
	base, err := repoPath(repo)
	if err != nil || id <= 0 {
		return fmt.Errorf("run %d of %q: not a repository's run", id, repo)
	}
	_, err = c.call(ctx, http.MethodPost, fmt.Sprintf("%s/actions/runs/%d/cancel", base, id), c.admin, nil)
	var h *HTTPError
	if errors.As(err, &h) && h.Status == http.StatusNotFound {
		return nil
	}
	return err
}
