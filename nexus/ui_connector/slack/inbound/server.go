package slackinbound

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	slackapi "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/temporal-community/temporal-agent-kit/nexus/ui_connector/protocol"
	"github.com/temporal-community/temporal-agent-kit/nexus/ui_connector/router"
	"github.com/temporal-community/temporal-agent-kit/nexus/ui_connector/slack"
	"github.com/temporal-community/temporal-agent-kit/nexus/ui_connector/slack/interaction"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

const (
	routeEvents       = "/slack/events"
	routeInteractions = "/slack/interactions"
	defaultIdentity   = "default"
)

// ErrInvalidEvent marks a body that HandleEvent cannot parse as an Events API
// payload. Retrying the same body fails the same way.
var ErrInvalidEvent = errors.New("invalid Slack event")

// EventHandler forwards Slack Events API messages to router workflows. It does
// not check Slack's signature: give it only events that were verified already,
// such as those a webhook gateway passes on. NewServer uses one for its events
// route.
type EventHandler struct {
	tc                  client.Client
	taskQueue           string
	identity            string
	botUserID           string
	allowedBotIDs       map[string]struct{}
	guideOnFirstContact bool
}

type webhookServer struct {
	events         *EventHandler
	signingSecret  string
	slack          *slackapi.Client
	responseClient *http.Client
	mux            *http.ServeMux
}

// Options configures NewServer and NewEventHandler.
type Options struct {
	// Identity separates workflow IDs in a shared namespace. Empty uses "default".
	Identity string
	// BotUserID is the bot's own user ID, for mention detection. Empty treats every
	// message as a mention.
	BotUserID string
	// AllowedBotIDs lists the bots whose messages this server accepts.
	AllowedBotIDs []string
	// GuideOnFirstContact posts the handler guide when a mention starts a session.
	GuideOnFirstContact bool
	// Slack opens a form directly from a guide button that carries its fields. Nil
	// sends every form click through a router workflow. NewEventHandler ignores it.
	Slack *slackapi.Client
}

// NewEventHandler returns a handler for Slack events whose signature the caller
// has checked. Use the same task queue as the worker.
func NewEventHandler(tc client.Client, taskQueue string, opts Options) *EventHandler {
	identity := opts.Identity
	if identity == "" {
		identity = defaultIdentity
	}
	allowedBotIDSet := make(map[string]struct{}, len(opts.AllowedBotIDs))
	for _, id := range opts.AllowedBotIDs {
		allowedBotIDSet[id] = struct{}{}
	}
	return &EventHandler{
		tc:                  tc,
		taskQueue:           taskQueue,
		identity:            identity,
		botUserID:           opts.BotUserID,
		allowedBotIDs:       allowedBotIDSet,
		guideOnFirstContact: opts.GuideOnFirstContact,
	}
}

// NewServer wires up a Slack webhook handler.
func NewServer(tc client.Client, taskQueue, signingSecret string, opts Options) *webhookServer {
	s := &webhookServer{
		events:        NewEventHandler(tc, taskQueue, opts),
		signingSecret: signingSecret,
		slack:         opts.Slack,
		responseClient: &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		mux: http.NewServeMux(),
	}
	s.mux.HandleFunc(routeEvents, s.handleEvents)
	s.mux.HandleFunc(routeInteractions, s.handleInteractions)
	return s
}

func (s *webhookServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := s.verifySlackRequest(r); err != nil {
		http.Error(w, "invalid Slack signature", http.StatusUnauthorized)
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *webhookServer) verifySlackRequest(r *http.Request) error {
	verifier, err := slackapi.NewSecretsVerifier(r.Header, s.signingSecret)
	if err != nil {
		return fmt.Errorf("create Slack signature verifier: %w", err)
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("read Slack request body: %w", err)
	}
	if _, err := verifier.Write(body); err != nil {
		return fmt.Errorf("hash Slack request body: %w", err)
	}
	if err := verifier.Ensure(); err != nil {
		return fmt.Errorf("verify Slack request signature: %w", err)
	}

	// Restore the exact raw body after signature verification so the route
	// handler can parse it normally.
	r.Body = io.NopCloser(bytes.NewReader(body))
	return nil
}

func (s *webhookServer) handleEvents(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	evt, err := parseEvent(body)
	if err != nil {
		http.Error(w, "failed to parse event", http.StatusBadRequest)
		return
	}

	if evt.Type == slackevents.URLVerification {
		var challenge slackevents.EventsAPIURLVerificationEvent
		if err := json.Unmarshal(body, &challenge); err != nil {
			http.Error(w, "failed to parse challenge", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprint(w, challenge.Challenge)
		return
	}

	// Return HTTP 200 for ignored events and failed starts to prevent Slack retries.
	if err := s.events.handle(r.Context(), evt); err != nil {
		log.Printf("Failed to forward Slack event: %v", err)
	}
	w.WriteHeader(http.StatusOK)
}

// HandleEvent handles one Events API request body. A message is forwarded when it
// mentions the bot, or when it replies in a thread that has a router workflow.
// Messages from bots not in Options.AllowedBotIDs are dropped. Other events,
// including Slack's URL check, are ignored.
//
// It returns an error wrapping ErrInvalidEvent when the body does not parse, and
// another error when the router workflow does not start.
func (h *EventHandler) HandleEvent(ctx context.Context, body []byte) error {
	evt, err := parseEvent(body)
	if err != nil {
		return err
	}
	return h.handle(ctx, evt)
}

func parseEvent(body []byte) (slackevents.EventsAPIEvent, error) {
	evt, err := slackevents.ParseEvent(json.RawMessage(body), slackevents.OptionNoVerifyToken())
	if err != nil {
		return evt, fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}
	return evt, nil
}

func (h *EventHandler) handle(ctx context.Context, evt slackevents.EventsAPIEvent) error {
	if evt.Type != slackevents.CallbackEvent {
		return nil
	}
	ev, ok := evt.InnerEvent.Data.(*slackevents.MessageEvent)
	if !ok || (ev.BotID != "" && !h.isAllowedBot(ev.BotID)) {
		return nil
	}
	mentioned := h.isMentioned(ev)
	switch {
	case mentioned:
		return h.signalIncomingMessage(ctx, ev, mentioned, h.isFirstContact(ctx, ev))
	case ev.ThreadTimeStamp != "" && h.threadHasBotSession(ctx, ev.Channel, ev.ThreadTimeStamp):
		return h.signalIncomingMessage(ctx, ev, mentioned, false)
	}
	return nil
}

func (h *EventHandler) isMentioned(ev *slackevents.MessageEvent) bool {
	return h.botUserID == "" || strings.Contains(ev.Text, "<@"+h.botUserID+">")
}

// isFirstContact checks for a new thread or a thread with no router workflow.
func (h *EventHandler) isFirstContact(ctx context.Context, ev *slackevents.MessageEvent) bool {
	if !h.guideOnFirstContact {
		return false
	}
	if ev.ThreadTimeStamp == "" || ev.ThreadTimeStamp == ev.TimeStamp {
		return true
	}
	return !h.threadHasBotSession(ctx, ev.Channel, ev.ThreadTimeStamp)
}

func (h *EventHandler) stripBotMention(text string) string {
	if h.botUserID == "" {
		return text
	}
	return strings.TrimSpace(strings.ReplaceAll(text, "<@"+h.botUserID+">", ""))
}

func (h *EventHandler) isAllowedBot(botID string) bool {
	_, ok := h.allowedBotIDs[botID]
	return ok
}

func threadSessionID(channel, threadRoot string) string {
	return fmt.Sprintf("slack:%s:%s", channel, threadRoot)
}

// threadHasBotSession checks for a router workflow in the thread. This avoids
// backend queries for replies in threads that have no bot interaction.
func (h *EventHandler) threadHasBotSession(ctx context.Context, channel, threadRoot string) bool {
	prefix := router.RouterWorkflowIDPrefix(h.identity, threadSessionID(channel, threadRoot))
	resp, err := h.tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query:    fmt.Sprintf("WorkflowId STARTS_WITH %q", prefix),
		PageSize: 1,
	})
	if err != nil {
		log.Printf("threadHasBotSession: list workflows for prefix %s failed: %v", prefix, err)
		return false
	}
	return len(resp.GetExecutions()) > 0
}

func (h *EventHandler) signalIncomingMessage(ctx context.Context, ev *slackevents.MessageEvent, mentioned, firstContact bool) error {
	threadRoot := ev.ThreadTimeStamp
	if threadRoot == "" {
		threadRoot = ev.TimeStamp
	}
	sessionID := threadSessionID(ev.Channel, threadRoot)
	req := protocol.Request{SessionID: sessionID, Message: &protocol.Message{
		Text:                    h.stripBotMention(ev.Text),
		Sender:                  ev.User,
		RequiresExistingSession: !mentioned,
		FirstContact:            firstContact,
	}}
	addr := slack.Address{SessionID: sessionID, Channel: ev.Channel, ThreadTS: threadRoot, UserID: ev.User}
	return h.startWorkflow(ctx, router.RouterWorkflowID(h.identity, sessionID, ev.TimeStamp), req, addr)
}

func (h *EventHandler) startWorkflow(ctx context.Context, wfID string, req protocol.Request, addr slack.Address) error {
	address, err := json.Marshal(addr)
	if err != nil {
		return fmt.Errorf("encode address for %s: %w", wfID, err)
	}
	if _, err := h.tc.ExecuteWorkflow(ctx,
		client.StartWorkflowOptions{ID: wfID, TaskQueue: h.taskQueue},
		router.WorkflowName,
		router.Input{Request: req, Address: address},
	); err != nil {
		return fmt.Errorf("start connector workflow %s: %w", wfID, err)
	}
	return nil
}

// startWorkflow starts a router workflow for an interaction. Slack gets HTTP 200
// either way, so a failure is only logged.
func (s *webhookServer) startWorkflow(ctx context.Context, wfID string, req protocol.Request, addr slack.Address) {
	if err := s.events.startWorkflow(ctx, wfID, req, addr); err != nil {
		log.Printf("Failed to forward Slack interaction: %v", err)
	}
}

// sessionAddress returns the address of a thread-scoped session ID
// ("slack:<channel>:<threadRoot>").
func sessionAddress(sessionID string) slack.Address {
	addr := slack.Address{SessionID: sessionID}
	parts := strings.SplitN(sessionID, ":", 3)
	if len(parts) > 1 {
		addr.Channel = parts[1]
	}
	if len(parts) > 2 {
		addr.ThreadTS = parts[2]
	}
	return addr
}

// handleInteractions handles POST /slack/interactions: Block Kit button clicks and
// modal submissions.
func (s *webhookServer) handleInteractions(w http.ResponseWriter, r *http.Request) {
	var payload slackapi.InteractionCallback
	if err := json.Unmarshal([]byte(r.FormValue("payload")), &payload); err != nil {
		http.Error(w, "failed to parse interaction payload", http.StatusBadRequest)
		return
	}

	switch payload.Type {
	case slackapi.InteractionTypeBlockActions:
	actions:
		for _, action := range payload.ActionCallback.BlockActions {
			switch {
			case action.ActionID == interaction.ActionApprove ||
				action.ActionID == interaction.ActionAlwaysAllow ||
				action.ActionID == interaction.ActionDeny:
				s.handleApprovalClick(r.Context(), payload, action)
				break actions
			case strings.HasPrefix(action.ActionID, interaction.ActionOpenFormPrefix):
				s.handleFormClick(r.Context(), payload, action)
				break actions
			}
		}
		w.WriteHeader(http.StatusOK)

	case slackapi.InteractionTypeViewSubmission:
		s.handleFormSubmission(w, r.Context(), payload)

	default:
		w.WriteHeader(http.StatusOK)
	}
}

// Remove approval buttons before starting the decision workflow. This prevents
// the response_url update from replacing the backend's final decision later.
func (s *webhookServer) handleApprovalClick(ctx context.Context, payload slackapi.InteractionCallback, action *slackapi.BlockAction) {
	var val interaction.ApprovalButtonValue
	if err := json.Unmarshal([]byte(action.Value), &val); err != nil {
		log.Printf("handleInteractions: failed to decode approval button value: %v", err)
		return
	}

	verdict := "Denied"
	switch {
	case val.Approved && val.Remember:
		verdict = "Always allowed"
	case val.Approved:
		verdict = "Approved"
	}
	reason := fmt.Sprintf("%s by <@%s> in Slack.", verdict, payload.User.ID)

	if responseURL := payload.ResponseURL; responseURL != "" {
		body, _ := json.Marshal(map[string]any{
			"replace_original": true,
			"text":             fmt.Sprintf("🔐 `%s`: %s", val.ToolName, reason),
		})
		if err := s.postResponse(ctx, responseURL, body); err != nil {
			log.Printf("handleInteractions: response_url POST failed: %v", err)
		}
	}

	req := protocol.Request{SessionID: val.SessionID, Approval: &protocol.ApprovalDecision{
		ToolID:   val.ToolID,
		ToolName: val.ToolName,
		Approved: val.Approved,
		Remember: val.Remember,
		Reason:   reason,
	}}
	s.startWorkflow(ctx, router.RouterWorkflowID(s.events.identity, val.SessionID, "approval-"+val.ToolID), req, sessionAddress(val.SessionID))
}

// postResponse sends an interaction response only to Slack's HTTPS hook hosts.
func (s *webhookServer) postResponse(ctx context.Context, responseURL string, body []byte) error {
	u, err := url.Parse(responseURL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Fragment != "" {
		return fmt.Errorf("invalid Slack response URL")
	}
	var host string
	switch u.Host {
	case "hooks.slack.com":
		host = "hooks.slack.com"
	case "hooks.slack-gov.com":
		host = "hooks.slack-gov.com"
	default:
		return fmt.Errorf("invalid Slack response host")
	}
	// Construct the destination with a fixed scheme and host.
	target := url.URL{Scheme: "https", Host: host, Path: u.Path, RawPath: u.RawPath, RawQuery: u.RawQuery}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("could not create Slack response request")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.responseClient.Do(req)
	if err != nil {
		// A response URL contains a token. Do not include it in an error log.
		if urlErr, ok := err.(*url.Error); ok {
			err = urlErr.Err
		}
		return fmt.Errorf("Slack response request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Slack response returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// handleFormClick opens a form directly from inline fields or starts a router request.
// Slack's trigger_id expires about 3 seconds after the click.
func (s *webhookServer) handleFormClick(ctx context.Context, payload slackapi.InteractionCallback, action *slackapi.BlockAction) {
	var val interaction.FormButtonValue
	if err := json.Unmarshal([]byte(action.Value), &val); err != nil {
		log.Printf("handleInteractions: failed to decode form button value: %v", err)
		return
	}
	addr := sessionAddress(val.SessionID)
	if view, ok := interaction.FormViewFromButton(val, addr.ThreadTS); ok && s.slack != nil {
		if _, err := s.slack.OpenViewContext(ctx, payload.TriggerID, view); err != nil {
			log.Printf("handleInteractions: views.open for %s failed: %v", val.Handler, err)
		}
		return
	}
	addr.UserID = payload.User.ID
	addr.TriggerID = payload.TriggerID
	req := protocol.Request{SessionID: val.SessionID, OpenForm: &protocol.FormRequest{Handler: val.Handler}}
	s.startWorkflow(ctx, router.RouterWorkflowID(s.events.identity, val.SessionID, "form-"+payload.TriggerID), req, addr)
}

// Return field errors in the modal, or send the payload to the handler.
func (s *webhookServer) handleFormSubmission(w http.ResponseWriter, ctx context.Context, payload slackapi.InteractionCallback) {
	if payload.View.CallbackID != interaction.FormCallbackID {
		w.WriteHeader(http.StatusOK)
		return
	}
	meta, body, fieldErrors, err := interaction.DecodeFormSubmission(payload.View)
	if err != nil {
		log.Printf("handleInteractions: bad form submission: %v", err)
		w.WriteHeader(http.StatusOK)
		return
	}
	if len(fieldErrors) > 0 {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"response_action": "errors", "errors": fieldErrors})
		return
	}

	// Use the view ID to identify repeated deliveries of this submission.
	addr := sessionAddress(meta.SessionID)
	addr.ThreadTS = meta.ThreadID
	addr.UserID = payload.User.ID
	req := protocol.Request{SessionID: meta.SessionID, Call: &protocol.HandlerCall{Name: meta.Handler, Payload: body}}
	s.startWorkflow(ctx, router.RouterWorkflowID(s.events.identity, meta.SessionID, "call-"+payload.View.ID), req, addr)
	w.WriteHeader(http.StatusOK)
}
