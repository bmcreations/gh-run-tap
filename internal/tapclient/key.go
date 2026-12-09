package tapclient

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Key selects runs: a repo and exactly one of SHA, PR or Workflow.
type Key struct {
	Repo     string
	SHA      string
	Workflow string
	PR       int64
}

var hexRe = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)

// ErrBadKey wraps every Key validation failure.
var ErrBadKey = errors.New("bad key")

// Validate applies the hub's subscribe rules on the client side, so a
// command can refuse a bad key before it dials.
func (k Key) Validate() error {
	if !event.ValidRepo(strings.ToLower(k.Repo)) {
		return badKey("repo must be owner/name")
	}
	n := 0
	if k.SHA != "" {
		n++
		if !hexRe.MatchString(k.SHA) {
			return badKey("sha must be 7 to 64 hex characters")
		}
	}
	if k.PR != 0 {
		n++
		if k.PR < 1 {
			return badKey("pr must be at least 1")
		}
	}
	if k.Workflow != "" {
		n++
		if event.Sanitize(k.Workflow, event.WorkflowCap) == "" {
			return badKey("workflow is empty after sanitizing")
		}
	}
	if n != 1 {
		return badKey("give exactly one of sha, pr, workflow")
	}
	return nil
}

func badKey(msg string) error { return fmt.Errorf("%w: %s", ErrBadKey, msg) }

// Describe names the key in fixed text built from validated parts only:
// the repo, then "sha <hex>", "pr <n>" or "workflow <sanitized name>".
func (k Key) Describe() string {
	repo := strings.ToLower(k.Repo)
	switch {
	case k.SHA != "":
		return repo + " sha " + strings.ToLower(k.SHA)
	case k.PR != 0:
		return repo + " pr " + strconv.FormatInt(k.PR, 10)
	default:
		return repo + " workflow " + event.Sanitize(k.Workflow, event.WorkflowCap)
	}
}
