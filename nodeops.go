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
	"strconv"
	"strings"
	"time"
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
	if op == opCAClean {
		b, code = s.caCleanTarget(ctx, p, resp, candidates, explicit != "")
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

// caCleanTarget asks every configured backend, granted or not, for the node:
// backends may share a CA, so the certificate of a node owned outside the
// token's scope must not be revoked through a backend inside it. A certificate
// can exist without PuppetDB data, so a node no backend holds is cleaned on
// the explicit backend.
func (s *Server) caCleanTarget(ctx context.Context, p *principal, resp *opResponse, candidates []Backend, explicit bool) (Backend, int) {
	owner, code := s.resolveOwner(ctx, s.cfg.Backends, resp.Certname)
	switch {
	case code == http.StatusBadGateway:
		return Backend{}, finish(resp, http.StatusBadGateway, opResultUpstreamError, 0, "node lookup failed on a backend")
	case code == http.StatusNotFound && explicit:
		return candidates[0], 0
	case code == http.StatusNotFound:
		return Backend{}, finish(resp, http.StatusBadRequest, opResultBadRequest, 0, "node not found; pass ?backend=")
	}
	if _, err := s.authorize(p, resp.Operation, owner.Name, resp.Certname); err != nil {
		return Backend{}, deny(resp, errOwnerDenied)
	}
	if explicit {
		return candidates[0], 0
	}
	resp.Backend = owner.Name
	return owner, 0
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
func (s *Server) deactivateNode(ctx context.Context, b Backend, certname string) opStep {
	wait := s.commandWait()
	query := "command=deactivate%20node&version=" + fmt.Sprint(deactivateNodeVersion) +
		"&certname=" + url.QueryEscape(certname) +
		"&secondsToWaitForCompletion=" + strconv.FormatFloat(wait.Seconds(), 'f', -1, 64)
	body := map[string]string{"certname": certname, "producer_timestamp": s.now().UTC().Format(time.RFC3339Nano)}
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
		st.Detail = strings.TrimSpace(fmt.Sprintf("deactivation queued %s but not processed within %s; it may still apply", ack.UUID, wait))
	case ack.Error != "":
		st.Detail = s.redactDetail("command failed: " + ack.Error)
	case !ack.Processed || status < 200 || status > 299:
		st.Detail = "command not confirmed as processed"
	default:
		st.Status, st.Detail = opResultOK, strings.TrimSpace("command processed "+ack.UUID)
	}
	return st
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
	if len(text) > opDetailLimit {
		text = text[:opDetailLimit]
	}
	return text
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
