package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestWriterConflictHasDedicatedCode(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code any
	}{
		{fmt.Errorf("attach: %w", protocol.ErrSessionInUse), "session_in_use"},
		{protocol.ErrConflict, nil},
		{protocol.ErrBusy, nil},
	} {
		rec := httptest.NewRecorder()
		writeAgentError(rec, "runtime/models", tc.err)
		body := decodeBody(t, rec)
		if rec.Code != http.StatusConflict || body["ok"] != false || body["code"] != tc.code {
			t.Errorf("%v: %d %v", tc.err, rec.Code, body)
		}
	}
}

type catalogDriver struct {
	minimalDriver
	id            string
	caps          map[string]bool
	opens, writes int
}
type previewDriver struct{ *catalogDriver }
type catalogPeer struct {
	protocol.Peer
	owner         *catalogDriver
	model, effort string
}

func (d *catalogDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: d.id, Available: true, Capabilities: d.caps}
}
func (d *catalogDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	d.opens++
	peer, result, err := d.minimalDriver.Open(ctx, opts, sink)
	if opts.Model == "" {
		opts.Model = "a"
	}
	result.Model, result.Effort = opts.Model, opts.Effort
	return &catalogPeer{peer, d, opts.Model, opts.Effort}, result, err
}
func (d previewDriver) Preview(ctx context.Context) (capri.ModelCatalog, error) {
	return (&catalogPeer{model: "a"}).Models(ctx)
}
func (p *catalogPeer) Models(context.Context) (capri.ModelCatalog, error) {
	return capri.ModelCatalog{CurrentModelID: p.model, ReasoningEffort: p.effort, AvailableModels: []capri.CatalogModel{
		{ModelID: "a", Name: "Demo", SupportsReasoning: new(false), ContextWindow: 1000},
		{ModelID: "b", Name: "Demo", ReasoningEfforts: []string{"low", "high"}, ContextWindow: 2000},
		{ModelID: "off", Available: new(false)},
	}}, nil
}
func (p *catalogPeer) SetModel(_ context.Context, id, effort string) error {
	p.owner.writes++
	p.model = id
	if effort == "high" {
		p.effort = "low"
		return errors.New("high refused")
	}
	p.effort = effort
	return nil
}
func TestModelSelectionAcrossOrdinaryPeers(t *testing.T) {
	dir := t.TempDir()
	live := &catalogDriver{id: "ordinary", caps: map[string]bool{capri.ClientResponseCap: true, capri.Permissions: true, capri.SessionInfo: true, capri.ModelCatalogCap: true, capri.ModelSwitch: true, capri.ReasoningEffort: true}}
	read := &catalogDriver{id: "readonly", caps: map[string]bool{capri.ClientResponseCap: true, capri.Permissions: true, capri.SessionInfo: true, capri.ModelCatalogCap: true, capri.ModelSwitch: false}}
	preview := previewDriver{&catalogDriver{id: "discover", caps: map[string]bool{capri.ModelPreview: true, capri.ClientResponseCap: true, capri.Permissions: true, capri.SessionInfo: true, capri.ModelCatalogCap: true, capri.ModelSwitch: true, capri.ReasoningEffort: true, capri.ModelPreference: true}}}
	host := runtime.New(runtime.Config{Dir: dir}, live, read, preview)
	defer host.Shutdown()
	srv := New(config.Config{}, host)
	hello := readSSEHello(t, srv)
	for _, path := range []string{capri.StatusPath, capri.RuntimesPath} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1"+path, nil))
		if !reflect.DeepEqual(decodeBody(t, rec)["runtimes"], hello["runtimes"]) {
			t.Fatalf("different runtime capabilities on %s", path)
		}
	}
	for _, entry := range host.Snapshot().Runtimes {
		if entry.CapabilityVersion != capri.CapabilityVersion || !entry.Capabilities[capri.ModelCatalogCap] || entry.Capabilities[capri.ModelSwitch] != (entry.ID != read.id) || entry.Capabilities[capri.ModelPreview] != (entry.ID == preview.id) {
			t.Fatal(entry)
		}
	}
	for _, tc := range []struct {
		id   string
		code int
	}{{live.id, 422}, {preview.id, 200}, {read.id, 422}} {
		rec := postJSON(t, srv, capri.RuntimeModelsPath, `{"runtimeId":"`+tc.id+`"}`)
		if rec.Code != tc.code || preview.opens != 0 || live.opens != 0 || read.opens != 0 {
			t.Fatal(rec.Body)
		}
	}
	sid := createActiveSessionIn(t, srv, dir, live.id)
	other := createActiveSessionIn(t, srv, dir, read.id)
	for _, tc := range []struct {
		path, id, fields string
		code             int
	}{
		{capri.RuntimeModelsPath, other, `"runtimeId":"readonly"`, 200},
		{capri.RuntimeModelsPath, sid, `"runtimeId":"readonly"`, 404},
		{capri.SetModelPath, other, `"modelId":"a"`, 422},
		{capri.SetModelPath, sid, `"modelId":"b","runtimeId":"readonly"`, 404},
		{capri.SetModelPath, sid, `"modelId":"missing"`, 400},
		{capri.SetModelPath, sid, `"modelId":"off"`, 422},
		{capri.SetModelPath, sid, `"modelId":"b","reasoningEffort":"bad"`, 400},
	} {
		rec := postJSON(t, srv, tc.path, fmt.Sprintf(`{"sessionId":%q,%s}`, tc.id, tc.fields))
		if rec.Code != tc.code || live.writes != 0 || read.writes != 0 {
			t.Fatal(tc, rec.Code, rec.Body)
		}
	}
	events, stop := host.Subscribe()
	defer stop()
	body := fmt.Sprintf(`{"sessionId":%q,"modelId":"b","reasoningEffort":"high"}`, sid)
	for _, route := range []string{"direct", "root"} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, idemRequest("POST", "http://127.0.0.1"+capri.SetModelPath, body, "same-operation", route))
		data := decodeBody(t, rec)
		if route == "root" && rec.Header().Get(idemHeaderReplay) == "" {
			t.Fatal("write was not replayed")
		}
		if rec.Code != 200 || data["warning"] != "high refused" || data["models"].(map[string]any)["reasoningEffort"] != "low" || live.writes != 1 {
			t.Fatal(data)
		}
	}
	if info := host.SessionInfo(sid); info.Model.ModelID != "b" || info.Model.ReasoningEffort != "low" || info.ContextSize != 2000 {
		t.Fatal(info)
	}
	var updates int
	for len(events) > 0 {
		if ev := <-events; ev["type"] == "models_update" && ev["sessionId"] == sid {
			updates++
		}
	}
	if updates != 1 {
		t.Fatal("updates", updates)
	}
	if _, err := host.CloseSession(t.Context(), sid); err != nil {
		t.Fatal(err)
	}
	if data, err := host.RuntimeModels(t.Context(), live.id, sid); err != nil || data.CurrentModelID != "b" || data.ReasoningEffort != "low" {
		t.Fatal(data, err)
	}
	rec := postJSON(t, srv, capri.CreatePath, fmt.Sprintf(`{"cwd":%q,"runtimeId":"discover","runtimeModel":"b","runtimeEffort":"low"}`, dir))
	data := decodeBody(t, rec)
	if rec.Code != 200 || data["models"].(map[string]any)["currentModelId"] != "b" || preview.writes != 1 {
		t.Fatal(data)
	}
	rec = postJSON(t, srv, capri.PromptPath, fmt.Sprintf(`{"sessionId":%q,"blocks":[{"type":"text","text":"hold"}]}`, sid))
	if rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	waitEvent(t, events, func(ev capri.Event) bool { return ev["type"] == "client_request" && ev["sessionId"] == sid })
	if rec = postJSON(t, srv, capri.SetModelPath, body); rec.Code != 409 {
		t.Fatal(rec.Code, rec.Body)
	}
}
