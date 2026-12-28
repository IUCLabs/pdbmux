package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	nodeOpsPattern = apiV1Prefix + "nodes/{certname}/{operation}"

	// openvoxdb: http/command.clj:33-95 (params), command/constants.clj:21 (versions).
	pdbCommandPath        = "/pdb/cmd/v1"
	deactivateNodeVersion = 3
	// openvoxdb: admin.clj:54-69,98-100.
	pdbAdminCommandPath = "/pdb/admin/v1/cmd"
	// openvox-server: certificate_authority_core.clj:194-229,596-597.
	caCleanPath       = "/puppet-ca/v1/clean"
	caMissingCertsMsg = "The following certs do not exist"

	opDetailLimit = 512

	verifyFirstDelay = 100 * time.Millisecond
	verifyMaxDelay   = time.Second
	// verifyMinBudget is the least time worth leaving a lookup.
	verifyMinBudget = 50 * time.Millisecond
	// A failed command's reply carries a full Java stack trace.
	commandReplyLimit = 256 << 10
)

const (
	opResultOK            = "ok"
	opResultNotFound      = "not_found"
	opResultDenied        = "denied"
	opResultBadRequest    = "bad_request"
	opResultUpstreamError = "upstream_error"
	opResultPartial       = "partial"
)

type opStep struct {
	Operation      string `json:"operation"`
	Status         string `json:"status"`
	UpstreamStatus int    `json:"upstream_status"`
	Detail         string `json:"detail"`

	unconfirmed bool
}

type opResponse struct {
	Operation      string   `json:"operation"`
	Certname       string   `json:"certname"`
	Backend        string   `json:"backend"`
	Status         string   `json:"status"`
	UpstreamStatus int      `json:"upstream_status"`
	Detail         string   `json:"detail"`
	Steps          []opStep `json:"steps,omitempty"`

	reason string
}

// nodeOpsHandler answers only POST, before the token is read.
func (s *Server) nodeOpsHandler() http.Handler {
	inner := s.requireToken(http.HandlerFunc(s.handleNodeOp))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "only POST is supported", http.StatusMethodNotAllowed)
			return
		}
		inner.ServeHTTP(w, r)
	})
}

func (s *Server) handleNodeOp(w http.ResponseWriter, r *http.Request) {
	op := r.PathValue("operation")
	if !knownOperations[op] {
		http.NotFound(w, r)
		return
	}
	p, _ := principalFrom(r.Context())
	resp := &opResponse{Operation: op, Certname: r.PathValue("certname")}
	code := s.runNodeOp(r, p, resp)
	s.auditNodeOp(p, resp, code)
	label := resp.Backend
	if _, ok := s.backendByName(label); !ok {
		label = ""
	}
	s.opCounts.inc(op, label, resp.Status)
	writeAdminJSON(w, code, resp)
}

func (s *Server) auditNodeOp(p *principal, resp *opResponse, code int) {
	var subject, id string
	if p != nil {
		subject, id = p.Subject, p.ID
	}
	line := fmt.Sprintf("audit: subject=%q token_id=%q operation=%s certname=%q backend=%q result=%s http_status=%d upstream_status=%d",
		subject, id, resp.Operation, resp.Certname, resp.Backend, resp.Status, code, resp.UpstreamStatus)
	if resp.reason != "" {
		line += fmt.Sprintf(" reason=%q", resp.reason)
	}
	s.log.Print(line)
}

func (s *Server) runNodeOp(r *http.Request, p *principal, resp *opResponse) int {
	op, certname := resp.Operation, resp.Certname
	explicit := strings.TrimSpace(r.URL.Query().Get("backend"))
	var candidates []Backend
	if explicit != "" {
		resp.Backend = explicit
		b, known := s.backendByName(explicit)
		canonical, err := s.authorize(p, op, explicit, certname)
		switch {
		case err != nil && (known || !errors.Is(err, errBackendDenied)):
			return deny(resp, err)
		case !known:
			return deny(resp, errBackendUnknown)
		}
		certname, candidates = canonical, []Backend{b}
	} else {
		canonical, granted, err := s.grantedBackends(p, op, certname)
		if err != nil {
			return deny(resp, err)
		}
		certname, candidates = canonical, granted
	}
	resp.Certname = certname

	// A client hanging up must not abandon a clean between its two steps.
	ctx := context.WithoutCancel(r.Context())

	var b Backend
	var code int
	if op == opCAClean || op == opClean {
		b, code = s.scopedTarget(ctx, p, resp, candidates, explicit != "")
	} else {
		b, code = s.nodeTarget(ctx, resp, candidates, explicit != "")
	}
	if code != 0 {
		return code
	}
	if (op == opCAClean || op == opClean) && b.PuppetCAURL == "" {
		detail := "backend has no puppetca_url"
		if op == opCAClean && explicit == "" {
			detail += "; pass ?backend="
		}
		return finish(resp, http.StatusBadRequest, opResultBadRequest, 0, detail)
	}

	switch op {
	case opDeactivate:
		return finishStep(resp, s.deactivateNode(ctx, b, certname))
	case opDelete:
		return finishStep(resp, s.deleteNode(ctx, b, certname))
	case opCAClean:
		return finishStep(resp, s.caClean(ctx, b, certname))
	default:
		return s.cleanNode(ctx, b, resp)
	}
}

// nodeTarget picks the candidate holding the node; a zero code means go ahead.
func (s *Server) nodeTarget(ctx context.Context, resp *opResponse, candidates []Backend, explicit bool) (Backend, int) {
	owner, code := s.resolveOwner(ctx, candidates, resp.Certname)
	switch {
	case code == http.StatusBadGateway && explicit:
		return Backend{}, finish(resp, http.StatusBadGateway, opResultUpstreamError, 0, "node lookup failed on backend")
	case code == http.StatusBadGateway:
		return Backend{}, finish(resp, http.StatusBadGateway, opResultUpstreamError, 0, "node lookup failed on a backend; pass ?backend=")
	case code == http.StatusNotFound && explicit:
		return Backend{}, finish(resp, http.StatusNotFound, opResultNotFound, 0, "node not found on backend")
	case code == http.StatusNotFound:
		return Backend{}, finish(resp, http.StatusNotFound, opResultNotFound, 0, "node not found")
	}
	resp.Backend = owner.Name
	return owner, 0
}

// scopedTarget picks the backend for ca-clean and clean. Backends may share a CA,
// so it asks every configured backend, granted or not, for the node: the
// certificate of a node owned outside the token's scope must not be revoked
// through a backend inside it. A certificate can exist without PuppetDB data,
// so ca-clean of a node no backend holds runs on the explicit backend; clean
// never deactivates a node its backend does not hold.
func (s *Server) scopedTarget(ctx context.Context, p *principal, resp *opResponse, candidates []Backend, explicit bool) (Backend, int) {
	results, err := s.nodeHolders(ctx, s.cfg.Backends, resp.Certname)
	if err != nil {
		return Backend{}, finish(resp, http.StatusBadGateway, opResultUpstreamError, 0, "node lookup failed on a backend")
	}
	if len(results) == 0 {
		switch {
		case resp.Operation == opCAClean && explicit:
			return candidates[0], 0
		case resp.Operation == opCAClean:
			return Backend{}, finish(resp, http.StatusBadRequest, opResultBadRequest, 0, "node not found; pass ?backend=")
		case explicit:
			return Backend{}, finish(resp, http.StatusNotFound, opResultNotFound, 0, "node not found on backend")
		}
		return Backend{}, finish(resp, http.StatusNotFound, opResultNotFound, 0, "node not found")
	}
	owner, required := ownerOf(results, resp.Certname)
	for _, name := range required {
		if _, err := s.authorize(p, resp.Operation, name, resp.Certname); err != nil {
			return Backend{}, deny(resp, errOwnerDenied)
		}
	}
	if !explicit {
		b, _ := s.backendByName(owner)
		resp.Backend = owner
		return b, 0
	}
	if resp.Operation == opClean && !holds(results, candidates[0].Name) {
		return Backend{}, finish(resp, http.StatusNotFound, opResultNotFound, 0, "node not found on backend")
	}
	return candidates[0], 0
}

// ownerOf names the holder with the newest report, the earlier backend winning
// a tie, and the holders a token must be granted to act on the node: the owner
// alone, or every holder when a missing report timestamp or a tie leaves the
// owner uncertain.
func ownerOf(holders []backendResult, certname string) (string, []string) {
	var owner string
	var newest time.Time
	missing, tied := false, false
	all := make([]string, 0, len(holders))
	for _, h := range holders {
		all = append(all, h.name)
		var ts time.Time
		for _, rec := range h.records {
			if strings.EqualFold(rec.Certname, certname) {
				ts = parseTimestamp(rec.ReportTimestamp)
				break
			}
		}
		switch {
		case ts.IsZero():
			missing = true
		case owner != "" && ts.Equal(newest):
			tied = true
		case owner == "" || ts.After(newest):
			owner, newest, tied = h.name, ts, false
		}
	}
	if owner == "" {
		owner = all[0]
	}
	if missing || tied {
		return owner, all
	}
	return owner, []string{owner}
}

func holds(holders []backendResult, name string) bool {
	for _, h := range holders {
		if h.name == name {
			return true
		}
	}
	return false
}

// deny answers every refusal with the same body; which check failed goes to
// the audit line only.
func deny(resp *opResponse, err error) int {
	resp.reason = err.Error()
	return finish(resp, http.StatusForbidden, opResultDenied, 0, errForbidden.Error())
}

// cleanNode deactivates then revokes; a certificate already gone is the end
// state clean wants, so it does not fail the request.
func (s *Server) cleanNode(ctx context.Context, b Backend, resp *opResponse) int {
	deact := s.deactivateNode(ctx, b, resp.Certname)
	resp.Steps = append(resp.Steps, deact)
	if deact.unconfirmed {
		return finish(resp, http.StatusBadGateway, opResultUpstreamError, deact.UpstreamStatus, "deactivation not confirmed; certificate not cleaned")
	}
	if deact.Status != opResultOK {
		return finish(resp, http.StatusBadGateway, opResultUpstreamError, deact.UpstreamStatus, "deactivate failed; certificate not cleaned")
	}
	ca := s.caClean(ctx, b, resp.Certname)
	resp.Steps = append(resp.Steps, ca)
	switch ca.Status {
	case opResultOK:
		return finish(resp, http.StatusOK, opResultOK, ca.UpstreamStatus, "deactivated and certificate cleaned")
	case opResultNotFound:
		return finish(resp, http.StatusOK, opResultOK, ca.UpstreamStatus, "deactivated; certificate was already absent")
	}
	return finish(resp, http.StatusBadGateway, opResultPartial, ca.UpstreamStatus, "deactivated but certificate clean failed")
}

func finish(resp *opResponse, code int, status string, upstream int, detail string) int {
	resp.Status, resp.UpstreamStatus, resp.Detail = status, upstream, detail
	return code
}

func finishStep(resp *opResponse, st opStep) int {
	code := http.StatusOK
	switch st.Status {
	case opResultNotFound:
		code = http.StatusNotFound
	case opResultUpstreamError:
		code = http.StatusBadGateway
	}
	return finish(resp, code, st.Status, st.UpstreamStatus, st.Detail)
}

func (s *Server) backendByName(name string) (Backend, bool) {
	for _, b := range s.cfg.Backends {
		if b.Name == name {
			return b, true
		}
	}
	return Backend{}, false
}

// grantedBackends returns the backends p may run op on for certname. Only those
// are ever asked for the node, so a node held only where p has no grant is as
// unknown to p as one held nowhere, and a refusal comes before any lookup.
func (s *Server) grantedBackends(p *principal, op, certname string) (string, []Backend, error) {
	var granted []Backend
	var canonical string
	var first error
	for _, b := range s.cfg.Backends {
		c, err := s.authorize(p, op, b.Name, certname)
		if err == nil {
			canonical = c
			granted = append(granted, b)
			continue
		}
		if first == nil || !errors.Is(err, errBackendDenied) {
			first = err
		}
	}
	if len(granted) > 0 {
		return canonical, granted, nil
	}
	if first == nil {
		return "", nil, errBackendDenied
	}
	return "", nil, first
}

// nodeLookupQuery matches the certname whatever its state: without a
// node_state clause openvoxdb restricts /nodes to active nodes
// (http/query.clj:82-86,147-155; query_eng/engine.clj:2062-2070), and a node
// deactivated earlier still has to be found to be deleted.
func nodeLookupQuery(certname string) url.Values {
	q, _ := json.Marshal([]any{"and", []any{"=", "certname", certname}, []any{"=", "node_state", "any"}})
	return url.Values{"query": {string(q)}}
}

// nodeHolders returns the lookup results of the backends holding certname,
// and an error when any backend could not be asked.
func (s *Server) nodeHolders(ctx context.Context, backends []Backend, certname string) ([]backendResult, error) {
	results := s.fanOutTo(ctx, backends, nodesPath, nodeLookupQuery(certname))
	var holders []backendResult
	var failed error
	for _, res := range results {
		if res.err != nil {
			s.log.Printf("warning: node lookup on %q failed: %v", res.name, res.err)
			failed = errors.Join(failed, fmt.Errorf("%s: %w", res.name, res.err))
			continue
		}
		for _, rec := range res.records {
			if strings.EqualFold(rec.Certname, certname) {
				holders = append(holders, res)
				break
			}
		}
	}
	return holders, failed
}

// resolveOwner picks the backend holding certname among backends, the newest
// report winning when several do — the same rule buildFreshness applies to the
// merges. Any backend that could not be asked fails the lookup, because the one
// it would have named may be the true owner.
func (s *Server) resolveOwner(ctx context.Context, backends []Backend, certname string) (Backend, int) {
	holders, err := s.nodeHolders(ctx, backends, certname)
	if err != nil {
		return Backend{}, http.StatusBadGateway
	}
	if len(holders) == 0 {
		return Backend{}, http.StatusNotFound
	}
	name := buildFreshness(holders)[certname]
	if name == "" {
		name = holders[0].name
	}
	b, _ := s.backendByName(name)
	return b, http.StatusOK
}

// deactivateNode submits "deactivate node" v3 (payload schema nodes.clj:50-52)
// and waits for openvoxdb to process it (http/command.clj:142-166,266-292), so
// ok means applied rather than queued: the reply must say processed and not
// timed out. Only uuid, processed, timed_out and error are read from it; a
// failed command also carries a Java stack_trace, which never reaches detail.
// A command dropped as stale is still answered processed
// (scf/storage.clj deactivate-node!), so the node is looked up again and must
// show a deactivation no older than the one sent. Reads may come from a lagging
// replica, so the lookup is retried until cfg.Timeout, counted from the
// command, runs out.
func (s *Server) deactivateNode(ctx context.Context, b Backend, certname string) opStep {
	deadline := time.Now().Add(s.cfg.Timeout)
	wait := s.commandWait()
	query := "command=deactivate%20node&version=" + fmt.Sprint(deactivateNodeVersion) +
		"&certname=" + url.QueryEscape(certname) +
		"&secondsToWaitForCompletion=" + strconv.FormatFloat(wait.Seconds(), 'f', -1, 64)
	// openvoxdb reports timestamps to the millisecond.
	sent := s.now().UTC().Truncate(time.Millisecond)
	body := map[string]string{"certname": certname, "producer_timestamp": sent.Format(time.RFC3339Nano)}
	status, out, err := s.upstreamJSON(ctx, b, http.MethodPost, b.URL, pdbCommandPath, query, body, commandReplyLimit)
	st := s.step(b, opDeactivate, status, nil, err)
	if err != nil {
		return st
	}
	var ack struct {
		UUID      string `json:"uuid"`
		Processed bool   `json:"processed"`
		TimedOut  bool   `json:"timed_out"`
		Error     string `json:"error"`
	}
	st.Status = opResultUpstreamError
	switch {
	case json.Unmarshal(out, &ack) != nil:
		st.Detail = "unreadable command reply"
	case ack.TimedOut:
		st.Detail = joinWords("deactivation queued", commandUUID(ack.UUID), "but not processed within "+wait.String()+"; it may still apply")
	case ack.Error != "":
		s.log.Printf("warning: %s on %q failed: %q", opDeactivate, b.Name, truncateUTF8(ack.Error, 4096))
		st.Detail = "command failed on backend"
	case !ack.Processed || status < 200 || status > 299:
		st.Detail = "command not confirmed as processed"
	default:
		switch applied, err := s.awaitDeactivation(ctx, b, certname, sent, deadline); {
		case applied:
			st.Status, st.Detail = opResultOK, joinWords("command processed", commandUUID(ack.UUID))
		case err != nil:
			s.log.Printf("warning: verifying %s on %q failed: %v", opDeactivate, b.Name, err)
			st.Detail = "deactivation could not be verified"
		default:
			st.Detail, st.unconfirmed = joinWords("command processed", commandUUID(ack.UUID), "but deactivation not confirmed"), true
		}
	}
	return st
}

// awaitDeactivation polls until the deactivation shows or deadline passes; the
// error is the last lookup's, if it failed. A lookup cut short by deadline
// itself tells nothing, so the one before it decides.
func (s *Server) awaitDeactivation(parent context.Context, b Backend, certname string, sent, deadline time.Time) (bool, error) {
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	delay := verifyFirstDelay
	var last error
	looked := false
	for {
		applied, err := s.deactivationApplied(ctx, b, certname, sent)
		if applied {
			return true, nil
		}
		if err != nil && looked && ctx.Err() != nil && parent.Err() == nil {
			return false, last
		}
		last, looked = err, true
		if time.Until(deadline) < delay+verifyMinBudget {
			return false, last
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return false, last
		case <-t.C:
		}
		delay = min(delay*2, verifyMaxDelay)
	}
}

// deactivationApplied reports whether b holds certname deactivated at or after
// sent.
func (s *Server) deactivationApplied(ctx context.Context, b Backend, certname string, sent time.Time) (bool, error) {
	recs, _, err := s.queryBackend(ctx, b, nodesPath, nodeLookupQuery(certname))
	if err != nil {
		return false, err
	}
	for _, rec := range recs {
		if !strings.EqualFold(rec.Certname, certname) {
			continue
		}
		var node struct {
			Deactivated *string `json:"deactivated"`
		}
		if json.Unmarshal(rec.Raw, &node) != nil || node.Deactivated == nil {
			return false, nil
		}
		at := parseTimestamp(*node.Deactivated)
		return !at.IsZero() && !at.Before(sent), nil
	}
	return false, nil
}

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// commandUUID passes on only a UUID-shaped command id.
func commandUUID(id string) string {
	if uuidPattern.MatchString(id) {
		return id
	}
	return ""
}

func joinWords(words ...string) string {
	var kept []string
	for _, w := range words {
		if w != "" {
			kept = append(kept, w)
		}
	}
	return strings.Join(kept, " ")
}

// commandWait leaves openvoxdb time to answer before the client gives up.
func (s *Server) commandWait() time.Duration {
	return s.cfg.Timeout * 4 / 5
}

func (s *Server) deleteNode(ctx context.Context, b Backend, certname string) opStep {
	body := map[string]any{"command": "delete", "version": 1, "payload": map[string]string{"certname": certname}}
	status, out, err := s.upstreamJSON(ctx, b, http.MethodPost, b.URL, pdbAdminCommandPath, "", body, upstreamBodyLimit)
	st := s.step(b, opDelete, status, out, err)
	if st.Status == opResultOK {
		st.Detail = "deleted"
	}
	return st
}

// caClean answers 200 both when it revoked the certificate and when there was
// none, telling the two apart only by the text/plain message.
func (s *Server) caClean(ctx context.Context, b Backend, certname string) opStep {
	body := map[string][]string{"certnames": {certname}}
	status, out, err := s.upstreamJSON(ctx, b, http.MethodPut, b.PuppetCAURL, caCleanPath, "", body, upstreamBodyLimit)
	st := s.step(b, opCAClean, status, out, err)
	if st.Status == opResultOK && strings.HasPrefix(strings.TrimSpace(string(out)), caMissingCertsMsg) {
		st.Status = opResultNotFound
	}
	return st
}

// step relays a backend's own reply, redacted; a transport failure names
// addresses and resolvers, so the client gets a fixed text and the log the rest.
func (s *Server) step(b Backend, op string, status int, body []byte, err error) opStep {
	st := opStep{Operation: op, UpstreamStatus: status}
	switch {
	case err != nil:
		s.log.Printf("warning: %s on %q failed: %v", op, b.Name, err)
		st.Status, st.Detail = opResultUpstreamError, "backend unreachable"
	case status < 200 || status > 299:
		st.Status, st.Detail = opResultUpstreamError, s.redactDetail(string(body))
		if st.Detail == "" {
			st.Detail = http.StatusText(status)
		}
	default:
		st.Status, st.Detail = opResultOK, s.redactDetail(string(body))
	}
	return st
}

func (s *Server) redactDetail(text string) string {
	text = strings.TrimSpace(string(s.redactBackends([]byte(text))))
	return truncateUTF8(text, opDetailLimit)
}

// truncateUTF8 cuts text to at most limit bytes without splitting a rune.
func truncateUTF8(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

func (s *Server) upstreamJSON(ctx context.Context, b Backend, method, base, path, rawQuery string, payload any, limit int64) (int, []byte, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	target := strings.TrimRight(base, "/") + path
	if rawQuery != "" {
		target += "?" + rawQuery
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := s.clientFor(b.Name)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	return resp.StatusCode, out, err
}
