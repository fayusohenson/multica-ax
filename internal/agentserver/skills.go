package agentserver

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// skillsDir holds the skills the bridge writes for the session's runs.
func (sess *session) skillsDir() string { return filepath.Join(sess.dir, "skills") }

// skillsRevision digests the session's skill files. Only an idle session's
// files may change, so a turn reads them without a lock.
func (sess *session) skillsRevision() string {
	h := sha256.New()
	root := sess.skillsDir()
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		_, _ = fmt.Fprintf(h, "%d:%s%d:", len(rel), rel, len(data))
		_, _ = h.Write(data)
		return nil
	})
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Server) skillDirs(sess *session) []string {
	dirs := []string{sess.skillsDir()}
	if s.cfg.ImageSkills != "" {
		dirs = append(dirs, s.cfg.ImageSkills)
	}
	return dirs
}

// idle answers 409 and reports false while the session is busy: a running
// harness may be reading its skills.
func idle(w http.ResponseWriter, sess *session) bool {
	sess.mu.Lock()
	busy := sess.meta.Busy
	sess.mu.Unlock()
	if busy {
		http.Error(w, "the session is busy", http.StatusConflict)
	}
	return !busy
}

func (s *Server) deleteSkills(w http.ResponseWriter, _ *http.Request, sess *session) {
	if !idle(w, sess) {
		return
	}
	// The directory stays, so a harness listing it never meets a missing path.
	if err := errors.Join(os.RemoveAll(sess.skillsDir()), os.MkdirAll(sess.skillsDir(), 0o700)); err != nil {
		s.fail(w, "delete skills", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) writeSkillFile(w http.ResponseWriter, r *http.Request, sess *session) {
	name, rel := r.PathValue("name"), r.PathValue("path")
	if !filepath.IsLocal(name) || strings.ContainsAny(name, `/\`) || strings.HasPrefix(name, ".") || !filepath.IsLocal(rel) {
		http.Error(w, "skill name must be one directory name and the path must stay inside it", http.StatusBadRequest)
		return
	}
	if !idle(w, sess) {
		return
	}
	s.storeFile(w, r, filepath.Join(sess.skillsDir(), name, rel))
}
