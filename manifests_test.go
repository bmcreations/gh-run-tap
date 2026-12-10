// Package manifests_test checks the plugin, marketplace and registry
// manifests at the repository root against each other and against the
// rules of the tools that read them.
package manifests_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/plugins/gh-run-tap/skills"
)

const pluginName = "gh-run-tap"

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if dec.More() {
		t.Fatalf("%s: trailing data", path)
	}
}

type marketplace struct {
	Name     string         `json:"name"`
	Owner    map[string]any `json:"owner"`
	Metadata struct {
		Description string `json:"description"`
	} `json:"metadata"`
	Description string                                       `json:"description"`
	Skills      json.RawMessage                              `json:"skills"`
	Plugins     []struct{ Name, Source, Description string } `json:"plugins"`
}

type mcpServer struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

type plugin struct {
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Version     *string              `json:"version"`
	License     string               `json:"license"`
	MCPServers  map[string]mcpServer `json:"mcpServers"`
}

// Every JSON manifest parses, and they all name the same plugin and
// server.
func TestManifestsAgree(t *testing.T) {
	var claudeMkt, cursorMkt marketplace
	readJSON(t, ".claude-plugin/marketplace.json", &claudeMkt)
	readJSON(t, ".cursor-plugin/marketplace.json", &cursorMkt)
	var claudePlugin, cursorPlugin plugin
	readJSON(t, "plugins/gh-run-tap/.claude-plugin/plugin.json", &claudePlugin)
	readJSON(t, "plugins/gh-run-tap/.cursor-plugin/plugin.json", &cursorPlugin)
	// Claude Code reads .mcp.json at the plugin root; Cursor's plugin docs
	// document mcp.json, without the dot, and no inline mcpServers field.
	// readJSON fails the test when either file is missing.
	var mcp struct {
		MCPServers map[string]mcpServer `json:"mcpServers"`
	}
	readJSON(t, "plugins/gh-run-tap/.mcp.json", &mcp)
	var cursorMCP struct {
		MCPServers map[string]map[string]any `json:"mcpServers"`
	}
	readJSON(t, "plugins/gh-run-tap/mcp.json", &cursorMCP)
	var server map[string]any
	readJSON(t, "server.json", &server)

	for name, got := range map[string]string{
		"claude marketplace": claudeMkt.Name,
		"cursor marketplace": cursorMkt.Name,
		"claude plugin":      claudePlugin.Name,
		"cursor plugin":      cursorPlugin.Name,
		"skill":              skills.Name,
	} {
		if got != pluginName {
			t.Errorf("%s name = %q, want %q", name, got, pluginName)
		}
	}
	for name, m := range map[string]marketplace{"claude": claudeMkt, "cursor": cursorMkt} {
		if len(m.Plugins) != 1 || m.Plugins[0].Name != pluginName {
			t.Errorf("%s marketplace plugins = %+v", name, m.Plugins)
		}
		if m.Owner["name"] == "" || m.Owner["name"] == nil {
			t.Errorf("%s marketplace has no owner name", name)
		}
	}
	// Claude Code finds the skill in the plugin's skills directory; a
	// skills field in the marketplace or its plugin entry would replace
	// that.
	if claudeMkt.Skills != nil {
		t.Error(".claude-plugin/marketplace.json has a skills field")
	}
	var entries struct {
		Plugins []map[string]json.RawMessage `json:"plugins"`
	}
	readJSON(t, ".claude-plugin/marketplace.json", &entries)
	for _, p := range entries.Plugins {
		if _, ok := p["skills"]; ok {
			t.Errorf("plugin entry %s has a skills field", p["name"])
		}
	}
	if cursorMkt.Metadata.Description == "" {
		t.Error(".cursor-plugin/marketplace.json has no metadata.description")
	}
	if s, _ := server["name"].(string); !strings.HasSuffix(s, "/"+pluginName) {
		t.Errorf("server.json name = %q", s)
	}

	launcher := "scripts/gh-run-tap-mcp"
	if got := mcp.MCPServers[pluginName].Command; got != "${CLAUDE_PLUGIN_ROOT}/"+launcher {
		t.Errorf(".mcp.json command = %q", got)
	}
	// Cursor's docs do not say it expands ${CURSOR_PLUGIN_ROOT}, so the
	// Cursor plugin runs gh-run-tap from PATH, the same entry as the
	// README's install link (choice 11.4).
	if len(cursorMCP.MCPServers) != 1 {
		t.Errorf("mcp.json has %d servers, want 1", len(cursorMCP.MCPServers))
	}
	gb, _ := json.Marshal(cursorMCP.MCPServers[pluginName])
	wb, _ := json.Marshal(readmeCursorConfig(t))
	if !bytes.Equal(gb, wb) {
		t.Errorf("mcp.json %s = %s, want the README link's %s", pluginName, gb, wb)
	}
	if cursorPlugin.MCPServers != nil {
		t.Error("cursor plugin.json has an inline mcpServers field; the server belongs in mcp.json")
	}
	fi, err := os.Stat(filepath.Join("plugins", pluginName, launcher))
	if err != nil || fi.Mode().Perm()&0o111 == 0 {
		t.Errorf("launcher missing or not executable: %v", err)
	}
}

// The registry entry and both plugin manifests carry the release version.
// Claude Code updates an installed plugin only when its version changes.
func TestVersionsAgree(t *testing.T) {
	var server struct{ Version string }
	readJSON(t, "server.json", &server)
	var cursorPlugin, claudePlugin plugin
	readJSON(t, "plugins/gh-run-tap/.cursor-plugin/plugin.json", &cursorPlugin)
	readJSON(t, "plugins/gh-run-tap/.claude-plugin/plugin.json", &claudePlugin)
	if cursorPlugin.Version == nil || *cursorPlugin.Version != server.Version {
		t.Errorf("cursor plugin version %v, server.json %q", cursorPlugin.Version, server.Version)
	}
	if claudePlugin.Version == nil || *claudePlugin.Version != server.Version {
		t.Errorf("claude plugin version %v, server.json %q", claudePlugin.Version, server.Version)
	}
}

// npx skills add bmcreations/gh-run-tap reads .claude-plugin/marketplace.json
// and looks for skills/<name>/SKILL.md under each ./ source. The Cursor
// marketplace points at the same directory.
func TestMarketplaceSkillDiscovery(t *testing.T) {
	nameRE := regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	var claudeMkt, cursorMkt marketplace
	readJSON(t, ".claude-plugin/marketplace.json", &claudeMkt)
	readJSON(t, ".cursor-plugin/marketplace.json", &cursorMkt)
	var dirs []string
	for _, p := range claudeMkt.Plugins {
		if !strings.HasPrefix(p.Source, "./") {
			t.Errorf("claude source %q does not start with ./", p.Source)
			continue
		}
		dirs = append(dirs, filepath.Clean(p.Source))
	}
	for _, p := range cursorMkt.Plugins {
		if filepath.IsAbs(p.Source) || strings.Contains(p.Source, "..") {
			t.Errorf("cursor source %q leaves the repository", p.Source)
			continue
		}
		dirs = append(dirs, filepath.Clean(p.Source))
	}
	for _, dir := range dirs {
		p := filepath.Join(dir, "skills", pluginName, "SKILL.md")
		b, err := os.ReadFile(p)
		if err != nil {
			t.Errorf("%s: %v", dir, err)
			continue
		}
		fm, _, err := skills.Frontmatter(b)
		if err != nil {
			t.Errorf("%s: %v", p, err)
			continue
		}
		name := fm["name"]
		if n := len(name); n < 1 || n > 64 || !nameRE.MatchString(name) {
			t.Errorf("%s: name %q is not a valid skill name", p, name)
		}
		if name != filepath.Base(filepath.Dir(p)) {
			t.Errorf("%s: name %q is not the directory name", p, name)
		}
		if fm["description"] == "" {
			t.Errorf("%s: no description", p)
		}
	}
}

// server.json follows the MCP Registry schema of 2025-12-11 and the
// registry's publish checks.
func TestServerJSON(t *testing.T) {
	b, err := os.ReadFile("server.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(b) >= 128<<10 {
		t.Errorf("server.json is %d bytes", len(b))
	}
	var s struct {
		Schema      string `json:"$schema"`
		Name        string `json:"name"`
		Description string `json:"description"`
		Version     string `json:"version"`
		Repository  *struct {
			URL    string `json:"url"`
			Source string `json:"source"`
		} `json:"repository"`
		WebsiteURL string          `json:"websiteUrl"`
		Packages   json.RawMessage `json:"packages"`
	}
	readJSON(t, "server.json", &s)
	if s.Schema != "https://static.modelcontextprotocol.io/schemas/2025-12-11/server.schema.json" {
		t.Errorf("$schema = %q", s.Schema)
	}
	if s.Name != "io.github.bmcreations/gh-run-tap" || strings.Count(s.Name, "/") != 1 ||
		!regexp.MustCompile(`^[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+$`).MatchString(s.Name) {
		t.Errorf("name = %q", s.Name)
	}
	if n := len([]rune(s.Description)); n < 1 || n > 100 {
		t.Errorf("description is %d characters, want 1 to 100", n)
	}
	if s.Version == "" || len(s.Version) > 255 || strings.ContainsAny(s.Version, "^~<>=*| ") || s.Version == "latest" {
		t.Errorf("version %q is empty or a range", s.Version)
	}
	if s.Repository == nil || s.Repository.Source != "github" || !strings.HasPrefix(s.Repository.URL, "https://github.com/") {
		t.Errorf("repository = %+v", s.Repository)
	}
	if u, err := url.Parse(s.WebsiteURL); err != nil || u.Scheme != "https" || u.Host == "" {
		t.Errorf("websiteUrl = %q", s.WebsiteURL)
	}
	// No downloads (choice 11.4): the registry entry points at the
	// repository, and people install the binary with brew or go install.
	if s.Packages != nil {
		t.Error("server.json lists packages")
	}
}

// The README's Cursor install link decodes to the MCP server entry
// {"command":"gh-run-tap","args":["mcp"]}.
func TestReadmeCursorDeeplink(t *testing.T) {
	want := map[string]any{"command": "gh-run-tap", "args": []any{"mcp"}}
	gb, _ := json.Marshal(readmeCursorConfig(t))
	wb, _ := json.Marshal(want)
	if !bytes.Equal(gb, wb) {
		t.Errorf("config = %s, want %s", gb, wb)
	}
}

// readmeCursorConfig decodes the server entry in the README's one Cursor
// install link.
func readmeCursorConfig(t *testing.T) map[string]any {
	t.Helper()
	b, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	links := regexp.MustCompile("cursor://anysphere\\.cursor-deeplink/mcp/install\\?[^\\s`)\"<]+").FindAll(b, -1)
	if len(links) != 1 {
		t.Fatalf("README has %d Cursor install links, want 1", len(links))
	}
	u, err := url.Parse(string(links[0]))
	if err != nil {
		t.Fatal(err)
	}
	// Query parsing turns a raw + into a space, which breaks the base64.
	if strings.Contains(u.RawQuery, "+") {
		t.Errorf("query has a raw +: %s", u.RawQuery)
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		t.Fatal(err)
	}
	if q.Get("name") != pluginName {
		t.Errorf("name = %q", q.Get("name"))
	}
	raw, err := base64.StdEncoding.DecodeString(q.Get("config"))
	if err != nil {
		t.Fatalf("config is not base64: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("config is not JSON: %v", err)
	}
	return got
}
